use super::command_control::AMBIGUOUS_COMMAND_CODE;
use super::*;
use athena_proto::runtime::endpoint::v1::{
    command_result, endpoint_command, AttemptFailed, AttemptKilled, AttemptReconcileAction,
    CancelCommand, CommandReconcileAction, CommandReconcileDisposition, CommandResult,
    DrainEndpointCommand, EmptyCommandResult, EndpointCommand, ReconcilePlan, SessionFence,
    StartProcessSessionCommand, WriteWorkspaceFileCommand,
};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Mutex,
};

#[test]
fn explicit_failure_constructors_keep_certainty_independent_from_retryability() {
    for retryable in [false, true] {
        let known = EndpointApplicationError::known(
            FailureKind::Internal,
            "failed",
            "exact diagnostic",
            retryable,
        );
        let unknown = EndpointApplicationError::outcome_unknown(
            FailureKind::Internal,
            "failed",
            "exact diagnostic",
            retryable,
        );
        assert_eq!(known.certainty, FailureCertainty::Known);
        assert_eq!(unknown.certainty, FailureCertainty::Unknown);
        assert_eq!(known.retryable, retryable);
        assert_eq!(unknown.retryable, retryable);
        assert_eq!(known.kind, unknown.kind);
        assert_eq!(known.code, unknown.code);
        assert_eq!(known.message, unknown.message);
    }
}

#[test]
fn command_digest_covers_only_the_typed_payload() {
    let payload = DrainEndpointCommand { grace_seconds: 9 };
    let command = EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: 4,
        deadline_unix_ms: 1,
        payload_digest: Vec::new(),
        payload: Some(endpoint_command::Payload::Drain(payload)),
    };
    let digest = endpoint_command_payload_digest(&command);
    assert_eq!(
        digest,
        athena_proto::endpoint_command_payload_digest(&command)
    );
}

#[test]
fn accepted_command_recovery_validates_the_server_redelivery() {
    let mut command = EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: 4,
        deadline_unix_ms: 42,
        payload_digest: Vec::new(),
        payload: Some(endpoint_command::Payload::Drain(DrainEndpointCommand {
            grace_seconds: 9,
        })),
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    let recovered = crate::journal::PendingCommand {
        command_id: command.command_id.clone(),
        digest: hex_encode(&command.payload_digest),
        endpoint_id: "endpoint-1".to_owned(),
        connection_generation: 4,
        status: "accepted".to_owned(),
        result_id: None,
        result_bytes: None,
    };

    assert_eq!(
        validate_recovered_command(&recovered, command.clone())
            .expect("durable command")
            .encode_to_vec(),
        command.encode_to_vec()
    );
}

#[tokio::test]
async fn cancel_terminalizes_a_start_queued_behind_command_capacity() {
    assert_queued_command_cancellation(endpoint_command::Payload::StartProcessSession(
        StartProcessSessionCommand {
            process_session_id: Uuid::new_v4().to_string(),
            cmd: "touch must-not-run".to_owned(),
            ..Default::default()
        },
    ))
    .await;
}

#[tokio::test]
async fn cancel_terminalizes_an_image_build_queued_behind_command_capacity() {
    assert_queued_command_cancellation(endpoint_command::Payload::BuildImage(Default::default()))
        .await;
}

async fn assert_queued_command_cancellation(payload: endpoint_command::Payload) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let generation = 1;
    let mut start = EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: generation,
        payload: Some(payload),
        ..EndpointCommand::default()
    };
    start.payload_digest = endpoint_command_payload_digest(&start).to_vec();
    let mut cancel = EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: generation,
        payload: Some(endpoint_command::Payload::Cancel(CancelCommand {
            target_command_id: start.command_id.clone(),
            reason: "deterministic queued-start race".to_owned(),
        })),
        ..EndpointCommand::default()
    };
    cancel.payload_digest = endpoint_command_payload_digest(&cancel).to_vec();
    for command in [&start, &cancel] {
        journal
            .accept_command(
                &command.command_id,
                hex_encode(&command.payload_digest),
                &endpoint_id,
                generation,
            )
            .await
            .expect("accept command");
    }

    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let mut runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);
    let capacity = Arc::new(Semaphore::new(0));
    runtime
        .start_command(start.clone(), Arc::clone(&capacity), false)
        .await
        .expect("queue start");
    runtime
        .start_command(cancel.clone(), Arc::clone(&capacity), false)
        .await
        .expect("run control cancellation");

    let mut results = Vec::new();
    for _ in 0..2 {
        results.push(
            tokio::time::timeout(Duration::from_secs(2), runtime.command_completions.recv())
                .await
                .expect("cancellation completion timeout")
                .expect("completion channel")
                .expect("command result"),
        );
    }
    let cancelled = results
        .iter()
        .find(|result| result.command_id == start.command_id)
        .expect("queued start cancellation result");
    let Some(command_result::Outcome::Failure(failure)) = cancelled.outcome.as_ref() else {
        panic!("queued start must have a terminal cancellation failure");
    };
    assert_eq!(failure.code, "command_cancelled");

    capacity.add_permits(1);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(
        application.commands_handled.load(Ordering::Relaxed),
        1,
        "only the Cancel command may reach the application"
    );
    assert!(
        tokio::time::timeout(
            Duration::from_millis(100),
            runtime.command_completions.recv()
        )
        .await
        .is_err(),
        "terminalized start must not produce a second result"
    );
    let recovered = journal.recover().await.expect("recover command tombstone");
    let durable = recovered
        .commands
        .iter()
        .find(|command| command.command_id == start.command_id)
        .expect("durable target command");
    assert_eq!(durable.status, "completed");
}

#[tokio::test]
async fn completed_command_result_survives_process_generation_adoption() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    journal
        .record_connection(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 3,
            transport_session_id: Some(Uuid::new_v4().to_string()),
            role: JournalEndpointRole::Sync,
        })
        .await
        .expect("connection");
    let mut command = EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: 3,
        payload: Some(endpoint_command::Payload::Drain(DrainEndpointCommand {
            grace_seconds: 5,
        })),
        ..EndpointCommand::default()
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    journal
        .accept_command(
            command.command_id.clone(),
            hex_encode(&command.payload_digest),
            endpoint_id.clone(),
            3,
        )
        .await
        .expect("accept");
    journal
        .mark_command_running(command.command_id.clone())
        .await
        .expect("running");
    let result = CommandResult {
        command_id: command.command_id.clone(),
        result_id: Uuid::new_v4().to_string(),
        outcome: Some(command_result::Outcome::Completed(EmptyCommandResult {})),
        ..CommandResult::default()
    };
    journal
        .complete_command(
            command.command_id.clone(),
            result.result_id.clone(),
            result.encode_to_vec(),
        )
        .await
        .expect("complete");
    journal
        .adopt_process_generation(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 4,
            transport_session_id: None,
            role: JournalEndpointRole::Sync,
        })
        .await
        .expect("adopt generation");
    let recovered = journal.recover().await.expect("recover");
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        commands: vec![CommandReconcileAction {
            command_id: command.command_id,
            disposition: CommandReconcileDisposition::WaitForResult.into(),
            command: None,
        }],
        ..ReconcilePlan::default()
    };
    let application = Arc::new(IdleApplication);
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal, application, terminal_rx);
    runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &[],
            &endpoint_id,
            4,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("reconcile completed result");
    let frames = replay_frames(
        &SessionFence {
            compute_endpoint_id: endpoint_id,
            connection_generation: 4,
            transport_session_id: Uuid::new_v4().to_string(),
        },
        &plan,
        &recovered,
        false,
    )
    .expect("replay");
    let endpoint_session_request::Body::CommandResult(replayed) = &frames[0] else {
        panic!("expected completed command result");
    };
    assert_eq!(replayed.result_id, result.result_id);
    assert_eq!(
        replayed
            .fence
            .as_ref()
            .expect("current transport fence")
            .connection_generation,
        4
    );
}

#[tokio::test]
async fn acknowledged_reconciliation_retires_terminal_process_projection() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let command_id = Uuid::new_v4().to_string();
    let process_session_id = Uuid::new_v4().to_string();
    journal
        .accept_command(&command_id, "digest", &endpoint_id, 1)
        .await
        .expect("accept command");
    journal
        .mark_command_running(&command_id)
        .await
        .expect("run command");
    journal
        .complete_command(&command_id, "result", vec![1])
        .await
        .expect("complete command");
    journal
        .begin_process_session(&process_session_id, false)
        .await
        .expect("begin process session");
    journal
        .record_process_session_terminal(
            &process_session_id,
            "exited",
            b"done".to_vec(),
            4,
            0,
            false,
            Some(0),
            Some(command_id.clone()),
        )
        .await
        .expect("record terminal projection");
    let recovered = journal.recover().await.expect("recover completed command");
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        commands: vec![CommandReconcileAction {
            command_id: command_id.clone(),
            disposition: CommandReconcileDisposition::ResultAcknowledged.into(),
            command: None,
        }],
        ..ReconcilePlan::default()
    };
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);

    runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &[],
            &endpoint_id,
            1,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("reconcile acknowledged result");

    assert_eq!(
        application.command_acknowledgements.load(Ordering::Relaxed),
        1
    );
    let after = journal.recover().await.expect("recover retired result");
    assert!(after.commands.is_empty());
    assert!(after.process_sessions.is_empty());
}

#[tokio::test]
async fn sensitive_command_bodies_stay_out_of_sqlite_and_recover_from_server_redelivery() {
    const FILE_SECRET: &[u8] =
        b"ATHENA_FILE_COMMAND_SECRET_3f4af7f0_do_not_persist_in_endpoint_sqlite";

    fn command(generation: u64, payload: endpoint_command::Payload) -> EndpointCommand {
        let mut command = EndpointCommand {
            command_id: Uuid::new_v4().to_string(),
            target_connection_generation: generation,
            payload: Some(payload),
            ..EndpointCommand::default()
        };
        command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
        command
    }

    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    journal
        .record_connection(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 4,
            transport_session_id: None,
            role: JournalEndpointRole::Sync,
        })
        .await
        .expect("connection");
    let commands = vec![command(
        4,
        endpoint_command::Payload::WriteWorkspaceFile(WriteWorkspaceFileCommand {
            materialization: None,
            relative_path: "private.txt".to_owned(),
            content: FILE_SECRET.to_vec(),
            expected_sha256: None,
        }),
    )];
    for command in &commands {
        journal
            .accept_command(
                command.command_id.clone(),
                hex_encode(&command.payload_digest),
                endpoint_id.clone(),
                4,
            )
            .await
            .expect("accept command identity");
    }

    let recovered = journal.recover().await.expect("recover accepted commands");
    assert_eq!(recovered.commands.len(), commands.len());
    assert!(recovered
        .commands
        .iter()
        .all(|command| command.status == "accepted"));
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        commands: commands
            .iter()
            .cloned()
            .map(|command| CommandReconcileAction {
                command_id: command.command_id.clone(),
                disposition: CommandReconcileDisposition::Replay.into(),
                command: Some(command),
            })
            .collect(),
        ..ReconcilePlan::default()
    };
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let mut runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);
    let (replayed, generated_events) = runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &[],
            &endpoint_id,
            4,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("server-redelivered commands");
    assert!(generated_events.is_empty());
    assert_eq!(replayed.len(), commands.len());
    assert_eq!(replayed[0].command, commands[0]);
    assert!(replayed.iter().all(|command| !command.was_running));

    for replay in replayed {
        runtime
            .start_command(
                replay.command,
                Arc::new(Semaphore::new(1)),
                replay.was_running,
            )
            .await
            .expect("start recovered command");
    }
    for _ in 0..commands.len() {
        let result =
            tokio::time::timeout(Duration::from_secs(2), runtime.command_completions.recv())
                .await
                .expect("recovered command completion timeout")
                .expect("command completion channel")
                .expect("recovered command result");
        assert!(matches!(
            result.outcome,
            Some(command_result::Outcome::Completed(_))
        ));
    }
    assert_eq!(
        application.commands_handled.load(Ordering::Relaxed),
        commands.len()
    );
    assert!(journal
        .recover()
        .await
        .expect("recover completed commands")
        .commands
        .iter()
        .all(|command| command.status == "completed"));

    let database = directory.path().join("endpoint-journal.sqlite3");
    let wal = directory.path().join("endpoint-journal.sqlite3-wal");
    for path in [&database, &wal] {
        let bytes = std::fs::read(path)
            .unwrap_or_else(|error| panic!("read SQLite file {}: {error}", path.display()));
        assert!(
            !bytes
                .windows(FILE_SECRET.len())
                .any(|candidate| candidate == FILE_SECRET),
            "sensitive command body leaked into {}",
            path.display()
        );
    }
}

#[tokio::test]
async fn a_redelivered_running_ambiguous_command_does_not_repeat_its_side_effect() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    journal
        .record_connection(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 5,
            transport_session_id: None,
            role: JournalEndpointRole::Sync,
        })
        .await
        .expect("connection");
    let mut command = EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: 5,
        payload: Some(endpoint_command::Payload::GitPush(Default::default())),
        ..EndpointCommand::default()
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    journal
        .accept_command(
            command.command_id.clone(),
            hex_encode(&command.payload_digest),
            endpoint_id.clone(),
            5,
        )
        .await
        .expect("accept");
    journal
        .mark_command_running(command.command_id.clone())
        .await
        .expect("running point of no return");
    let recovered = journal.recover().await.expect("recover running command");
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        commands: vec![CommandReconcileAction {
            command_id: command.command_id.clone(),
            disposition: CommandReconcileDisposition::Replay.into(),
            command: Some(command),
        }],
        ..ReconcilePlan::default()
    };
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let mut runtime = EndpointRuntime::new(journal, application.clone(), terminal_rx);
    let (mut replayed, _) = runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &[],
            &endpoint_id,
            5,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("running command redelivery");
    let replay = replayed.pop().expect("one recovered command");
    assert!(replay.was_running);
    runtime
        .start_command(
            replay.command,
            Arc::new(Semaphore::new(1)),
            replay.was_running,
        )
        .await
        .expect("complete ambiguous command");
    let result = tokio::time::timeout(Duration::from_secs(2), runtime.command_completions.recv())
        .await
        .expect("ambiguous completion timeout")
        .expect("command completion channel")
        .expect("ambiguous command result");
    let Some(command_result::Outcome::Failure(failure)) = result.outcome else {
        panic!("running ambiguous command must terminate with a failure");
    };
    assert_eq!(failure.code, AMBIGUOUS_COMMAND_CODE);
    assert!(!failure.retryable);
    assert_eq!(
        failure.certainty,
        athena_proto::common::v1::FailureCertainty::Unknown as i32
    );
    assert_eq!(application.commands_handled.load(Ordering::Relaxed), 0);
}

#[test]
fn recovery_snapshot_id_is_stable_for_the_same_local_facts() {
    let snapshot = RecoverySnapshot::default();
    let first = recovery_state(&snapshot, &[]).expect("state");
    let second = recovery_state(&snapshot, &[]).expect("state");
    assert_eq!(first.snapshot_id, second.snapshot_id);
    assert!(Uuid::parse_str(&first.snapshot_id).is_ok());
}

#[test]
fn recovery_snapshot_uses_the_live_application_attempt_set() {
    let snapshot = RecoverySnapshot::default();
    let active = ActiveAttempt {
        execution_attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
    };

    let empty = recovery_state(&snapshot, &[]).expect("empty state");
    let live = recovery_state(&snapshot, std::slice::from_ref(&active)).expect("live state");

    assert_ne!(empty.snapshot_id, live.snapshot_id);
    assert_eq!(live.active_attempts, vec![active]);
}

#[test]
fn recovery_snapshot_reports_the_durable_running_phase() {
    let snapshot = RecoverySnapshot {
        commands: vec![crate::journal::PendingCommand {
            command_id: Uuid::new_v4().to_string(),
            digest: "00".repeat(32),
            endpoint_id: Uuid::new_v4().to_string(),
            connection_generation: 1,
            status: "running".to_owned(),
            result_id: None,
            result_bytes: None,
        }],
        ..RecoverySnapshot::default()
    };
    let recovery = recovery_state(&snapshot, &[]).expect("state");
    assert_eq!(recovery.commands.len(), 1);
    assert_eq!(
        LocalCommandPhase::try_from(recovery.commands[0].phase),
        Ok(LocalCommandPhase::Running)
    );
}

#[test]
fn running_commands_reexecute_only_with_an_exact_recovery_mechanism() {
    fn command(payload: endpoint_command::Payload) -> EndpointCommand {
        EndpointCommand {
            command_id: Uuid::new_v4().to_string(),
            target_connection_generation: 1,
            payload: Some(payload),
            ..EndpointCommand::default()
        }
    }

    let read = command(endpoint_command::Payload::GitStatus(Default::default()));
    assert_eq!(
        command_crash_replay_policy(&read),
        CrashReplayPolicy::Reexecute
    );
    let exact_publication = command(endpoint_command::Payload::PrepareExactPublication(
        Default::default(),
    ));
    assert_eq!(
        command_crash_replay_policy(&exact_publication),
        CrashReplayPolicy::Reexecute,
        "exact publication reconciles bundle registration by immutable revision"
    );
    let committed = command(endpoint_command::Payload::GitCommit(Default::default()));
    assert_eq!(
        command_crash_replay_policy(&committed),
        CrashReplayPolicy::Reexecute,
        "Git commit carries a command-keyed receipt"
    );
    let push = command(endpoint_command::Payload::GitPush(Default::default()));
    assert_eq!(
        command_crash_replay_policy(&push),
        CrashReplayPolicy::CompleteAmbiguous
    );
    let shell = command(endpoint_command::Payload::ExecuteRepositoryTool(
        athena_proto::runtime::endpoint::v1::ExecuteRepositoryToolCommand {
            tool_name: "run_command".to_owned(),
            ..Default::default()
        },
    ));
    assert_eq!(
        command_crash_replay_policy(&shell),
        CrashReplayPolicy::CompleteAmbiguous
    );
    let image_build = command(endpoint_command::Payload::BuildImage(Default::default()));
    assert_eq!(
        command_crash_replay_policy(&image_build),
        CrashReplayPolicy::CompleteAmbiguous
    );
    let image_inspection = command(endpoint_command::Payload::InspectImage(Default::default()));
    assert_eq!(
        command_crash_replay_policy(&image_inspection),
        CrashReplayPolicy::Reexecute
    );
    let patch = command(endpoint_command::Payload::ExecuteRepositoryTool(
        athena_proto::runtime::endpoint::v1::ExecuteRepositoryToolCommand {
            tool_name: "apply_patch".to_owned(),
            ..Default::default()
        },
    ));
    assert_eq!(
        command_crash_replay_policy(&patch),
        CrashReplayPolicy::Reexecute,
        "apply_patch carries a durable command-keyed transaction receipt"
    );

    let command_result::Outcome::Failure(failure) = ambiguous_command_outcome() else {
        panic!("ambiguity must be a structured terminal failure");
    };
    assert_eq!(failure.code, AMBIGUOUS_COMMAND_CODE);
    assert!(!failure.retryable);
    assert_eq!(
        failure.certainty,
        athena_proto::common::v1::FailureCertainty::Unknown as i32
    );
}

#[test]
fn drain_requires_every_durable_and_in_memory_owner_to_finish() {
    let mut progress = DrainProgress::default();
    assert!(progress.is_complete());
    progress.events = 1;
    assert!(!progress.is_complete());
    progress.events = 0;
    progress.application_pending = true;
    assert!(!progress.is_complete());
    assert_eq!(
        application_drain_grace(Duration::from_secs(20)),
        Duration::from_secs(15)
    );
}

struct IdleApplication;

impl EndpointRuntimeApplication for IdleApplication {
    fn snapshot(&self) -> EndpointRuntimeSnapshot {
        EndpointRuntimeSnapshot::default()
    }

    fn handle_command(
        &self,
        _command: EndpointCommand,
    ) -> ApplicationFuture<'_, command_result::Outcome> {
        Box::pin(async {
            Ok(command_result::Outcome::Completed(
                athena_proto::runtime::endpoint::v1::EmptyCommandResult {},
            ))
        })
    }

    fn accept_assignment(
        &self,
        _assignment: athena_proto::runtime::endpoint::v1::AttemptAssignment,
    ) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn cancel_dispatch(&self, _dispatch_id: String) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn continue_live(&self, _attempt: ActiveAttempt) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn discard_live(&self, _dispatch_id: String) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn cleanup_recovered(&self, _resource: ManagedResource) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn cleanup_pending_launch(&self, _pending: PendingLaunch) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn cleanup_fresh_process_execution_state(&self) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn begin_drain(&self, _grace: Duration) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Default)]
struct RecoveryRecordingApplication {
    commands_handled: AtomicUsize,
    command_acknowledgements: AtomicUsize,
    live_continuations: AtomicUsize,
    continued_attempts: Mutex<Vec<ActiveAttempt>>,
    recovered_cleanups: AtomicUsize,
    recovered_state_cleanups: AtomicUsize,
    recovery_operations: Mutex<Vec<&'static str>>,
    cleanup_fails: AtomicBool,
}

impl EndpointRuntimeApplication for RecoveryRecordingApplication {
    fn snapshot(&self) -> EndpointRuntimeSnapshot {
        EndpointRuntimeSnapshot::default()
    }

    fn handle_command(
        &self,
        _command: EndpointCommand,
    ) -> ApplicationFuture<'_, command_result::Outcome> {
        Box::pin(async {
            self.commands_handled.fetch_add(1, Ordering::Relaxed);
            Ok(command_result::Outcome::Completed(
                athena_proto::runtime::endpoint::v1::EmptyCommandResult {},
            ))
        })
    }

    fn command_result_acknowledged(&self, _command_id: String) -> ApplicationFuture<'_, ()> {
        Box::pin(async {
            self.command_acknowledgements
                .fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }

    fn accept_assignment(
        &self,
        _assignment: athena_proto::runtime::endpoint::v1::AttemptAssignment,
    ) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn cancel_dispatch(&self, _dispatch_id: String) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn continue_live(&self, attempt: ActiveAttempt) -> ApplicationFuture<'_, ()> {
        Box::pin(async move {
            self.continued_attempts.lock().unwrap().push(attempt);
            self.live_continuations.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }

    fn discard_live(&self, _dispatch_id: String) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn cleanup_recovered(&self, _resource: ManagedResource) -> ApplicationFuture<'_, ()> {
        Box::pin(async {
            self.recovery_operations
                .lock()
                .expect("recovery operation lock")
                .push("resource_cleanup");
            self.recovered_cleanups.fetch_add(1, Ordering::Relaxed);
            if self.cleanup_fails.load(Ordering::Relaxed) {
                return Err(EndpointApplicationError {
                    kind: FailureKind::Unavailable,
                    code: "injected_cleanup_failure".to_owned(),
                    message: "injected recovered-resource cleanup failure".to_owned(),
                    retryable: true,
                    certainty: athena_core_control::FailureCertainty::Known,
                    grpc_code: None,
                });
            }
            Ok(())
        })
    }

    fn cleanup_pending_launch(&self, _pending: PendingLaunch) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn cleanup_fresh_process_execution_state(&self) -> ApplicationFuture<'_, ()> {
        Box::pin(async {
            self.recovery_operations
                .lock()
                .expect("recovery operation lock")
                .push("execution_state_sweep");
            self.recovered_state_cleanups
                .fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }

    fn begin_drain(&self, _grace: Duration) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test]
async fn fresh_process_stale_recovery_retires_started_event_after_resource_cleanup() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let fence = AttemptFence {
        execution_attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        dispatch_token: "dispatch-capability".to_owned(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
    };
    let event_id = Uuid::new_v4().to_string();
    persist_attempt_event_draft(
        &journal,
        &AttemptEventDraft {
            event_id: event_id.clone(),
            attempt: fence.clone(),
            event: attempt_event::Event::ResourceCreated(Default::default()),
        },
    )
    .await
    .expect("persist started event");
    // Durable state after stale cleanup, interrupted before outbox acknowledgement.
    let mut recovered = journal
        .recover()
        .await
        .expect("recover interrupted cleanup");
    recovered.connection = Some(ConnectionFact {
        endpoint_id: endpoint_id.clone(),
        boot_id: Uuid::new_v4().to_string(),
        connection_generation: 8,
        transport_session_id: None,
        role: JournalEndpointRole::Runner,
    });
    assert!(recovered.resources.is_empty());
    let local_attempts = merge_pending_event_attempts(Vec::new(), &recovered)
        .expect("recover attempt from started event");
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);
    for disposition in [
        AttemptReconcileDisposition::Continue,
        AttemptReconcileDisposition::Cancel,
        AttemptReconcileDisposition::Stale,
    ] {
        let plan = ReconcilePlan {
            attempts: vec![AttemptReconcileAction {
                execution_attempt_id: fence.execution_attempt_id.clone(),
                dispatch_id: fence.dispatch_id.clone(),
                disposition: disposition.into(),
                attempt_fence: (disposition != AttemptReconcileDisposition::Stale)
                    .then(|| fence.clone()),
                reason: None,
            }],
            replay_attempt_event_ids: vec![event_id.clone()],
            ..ReconcilePlan::default()
        };
        let result = runtime
            .apply_reconciliation(
                &plan,
                &recovered,
                &local_attempts,
                &endpoint_id,
                8,
                AttemptRecoveryMode::FreshProcess,
            )
            .await;
        if disposition == AttemptReconcileDisposition::Stale {
            let (_, generated) = result.expect("finish interrupted stale cleanup");
            assert!(generated.is_empty());
            assert!(journal.recover().await.unwrap().events.is_empty());
        } else {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("omitted durable resource"));
            assert_eq!(journal.recover().await.unwrap().events.len(), 1);
            assert!(application.recovery_operations.lock().unwrap().is_empty());
        }
    }
    assert_eq!(application.recovered_cleanups.load(Ordering::Relaxed), 0);
    assert_eq!(
        application.recovered_state_cleanups.load(Ordering::Relaxed),
        1
    );
    assert_eq!(application.live_continuations.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn fresh_process_reconciliation_sweeps_execution_state_once() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal, application.clone(), terminal_rx);
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        ..ReconcilePlan::default()
    };

    runtime
        .apply_reconciliation(
            &plan,
            &RecoverySnapshot::default(),
            &[],
            &Uuid::new_v4().to_string(),
            1,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("fresh-process reconciliation");
    assert_eq!(
        application.recovered_state_cleanups.load(Ordering::Relaxed),
        1
    );

    runtime
        .apply_reconciliation(
            &plan,
            &RecoverySnapshot::default(),
            &[],
            &Uuid::new_v4().to_string(),
            1,
            AttemptRecoveryMode::LiveReconnect,
        )
        .await
        .expect("live reconciliation");
    assert_eq!(
        application.recovered_state_cleanups.load(Ordering::Relaxed),
        1
    );
}

async fn assert_live_reconnect_only_continues(identity: crate::journal::ManagedResourceIdentity) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal, application.clone(), terminal_rx);
    let endpoint_id = Uuid::new_v4().to_string();
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let backend_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: Uuid::new_v4().to_string(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
        },
        execution_generation: 7,
        identity,
    };
    let local_attempts = vec![active_attempt_from_resource(&resource).unwrap()];
    let recovered = RecoverySnapshot {
        connection: Some(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 7,
            transport_session_id: Some(Uuid::new_v4().to_string()),
            role: JournalEndpointRole::Runner,
        }),
        resources: vec![resource],
        ..RecoverySnapshot::default()
    };
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        attempts: vec![AttemptReconcileAction {
            execution_attempt_id: attempt_id.clone(),
            dispatch_id: dispatch_id.clone(),
            disposition: AttemptReconcileDisposition::Continue.into(),
            reason: None,
            attempt_fence: Some(AttemptFence {
                execution_attempt_id: attempt_id,
                dispatch_id,
                dispatch_token: "fresh-recovery-capability".to_owned(),
                compute_endpoint_backend_id: backend_id,
            }),
        }],
        commands: Vec::new(),
        replay_attempt_event_ids: Vec::new(),
    };

    for reconnect in 0..3 {
        let mut plan = plan.clone();
        plan.attempts[0]
            .attempt_fence
            .as_mut()
            .unwrap()
            .dispatch_token = format!("recovery-only-capability-{reconnect}");
        runtime
            .apply_reconciliation(
                &plan,
                &recovered,
                &local_attempts,
                &endpoint_id,
                7,
                AttemptRecoveryMode::LiveReconnect,
            )
            .await
            .expect("live reconnect");
    }

    assert_eq!(application.live_continuations.load(Ordering::Relaxed), 3);
    assert_eq!(
        *application.continued_attempts.lock().unwrap(),
        vec![local_attempts[0].clone(); 3],
        "only the validated identity crosses into the live application",
    );
    assert_eq!(application.recovered_cleanups.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn live_process_reconnect_continues_without_recovery() {
    assert_live_reconnect_only_continues(crate::journal::ManagedResourceIdentity::Process {
        pid: 42,
        process_start_id: "boot:42".to_owned(),
        process_group_id: 42,
    })
    .await;
}

#[tokio::test]
async fn live_container_reconnect_continues_without_second_monitor() {
    assert_live_reconnect_only_continues(crate::journal::ManagedResourceIdentity::Docker {
        docker_host: "unix:///tmp/athena-test-docker.sock".to_owned(),
        container_id: "container-a".to_owned(),
        ownership_label: "athena.attempt=test".to_owned(),
    })
    .await;
}

async fn assert_fresh_process_fails_and_reaps(
    identity: crate::journal::ManagedResourceIdentity,
    cleanup_fails: bool,
) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let backend_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: Uuid::new_v4().to_string(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
        },
        execution_generation: 8,
        identity,
    };
    let recovered = RecoverySnapshot {
        connection: Some(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 8,
            transport_session_id: None,
            role: JournalEndpointRole::Runner,
        }),
        resources: vec![resource.clone()],
        ..RecoverySnapshot::default()
    };
    let local_attempts = vec![active_attempt_from_resource(&resource).unwrap()];
    let fresh_capability = "fresh-restart-failure-capability";
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        attempts: vec![AttemptReconcileAction {
            execution_attempt_id: attempt_id,
            dispatch_id,
            disposition: AttemptReconcileDisposition::Continue.into(),
            reason: None,
            attempt_fence: Some(AttemptFence {
                execution_attempt_id: local_attempts[0].execution_attempt_id.clone(),
                dispatch_id: local_attempts[0].dispatch_id.clone(),
                dispatch_token: fresh_capability.to_owned(),
                compute_endpoint_backend_id: backend_id,
            }),
        }],
        ..ReconcilePlan::default()
    };
    let application = Arc::new(RecoveryRecordingApplication {
        cleanup_fails: AtomicBool::new(cleanup_fails),
        ..RecoveryRecordingApplication::default()
    });
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);

    let result = runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &local_attempts,
            &endpoint_id,
            8,
            AttemptRecoveryMode::FreshProcess,
        )
        .await;
    if cleanup_fails {
        result.expect_err("injected cleanup failure");
    } else {
        let (_, generated) = result.expect("fresh-process reconciliation");
        assert_eq!(generated.len(), 1);
        let failed = generated[0]
            .event
            .as_ref()
            .and_then(|event| match event {
                attempt_event::Event::Failed(failed) => Some(failed),
                _ => None,
            })
            .expect("retryable restart failure");
        let failure = failed.failure.as_ref().expect("typed failure");
        assert_eq!(failure.code, "endpoint_restarted");
        assert!(failure.retryable);
        assert_eq!(
            generated[0]
                .attempt
                .as_ref()
                .expect("fresh attempt fence")
                .dispatch_token,
            fresh_capability
        );
    }
    assert_eq!(application.live_continuations.load(Ordering::Relaxed), 0);
    assert_eq!(application.recovered_cleanups.load(Ordering::Relaxed), 1);
    assert_eq!(
        application
            .recovery_operations
            .lock()
            .expect("recovery operation lock")
            .as_slice(),
        if cleanup_fails {
            &["resource_cleanup"][..]
        } else {
            &["resource_cleanup", "execution_state_sweep"][..]
        }
    );
    assert_eq!(
        application.recovered_state_cleanups.load(Ordering::Relaxed),
        if cleanup_fails { 0 } else { 1 }
    );
    let durable = journal
        .recover()
        .await
        .expect("restart failure persisted before cleanup");
    assert_eq!(durable.events.len(), 1);
    let failed =
        AttemptEvent::decode(durable.events[0].event_bytes.as_slice()).expect("typed failure");
    assert!(matches!(
        failed.event,
        Some(attempt_event::Event::Failed(AttemptFailed {
            failure: Some(failure),
            ..
        })) if failure.code == "endpoint_restarted" && failure.retryable
    ));
}

#[tokio::test]
async fn fresh_process_reaps_every_backend_and_emits_a_retryable_failure() {
    for identity in [
        crate::journal::ManagedResourceIdentity::Process {
            pid: 42,
            process_start_id: "boot:42".to_owned(),
            process_group_id: 42,
        },
        crate::journal::ManagedResourceIdentity::Docker {
            docker_host: "unix:///tmp/athena-test-docker.sock".to_owned(),
            container_id: "container-a".to_owned(),
            ownership_label: "athena.attempt=test".to_owned(),
        },
        crate::journal::ManagedResourceIdentity::Kubernetes {
            target: crate::kubernetes::KubernetesTarget {
                server: "https://cluster.example".to_owned(),
                certificate_authority_data: None,
                tls_server_name: None,
                insecure_skip_tls_verify: false,
            },
            namespace: "compute".to_owned(),
            name: "athena-attempt".to_owned(),
            uid: "durable-uid".to_owned(),
        },
    ] {
        assert_fresh_process_fails_and_reaps(identity, false).await;
    }
}

#[tokio::test]
async fn fresh_process_persists_retryable_failure_before_cleanup_failure() {
    assert_fresh_process_fails_and_reaps(
        crate::journal::ManagedResourceIdentity::Docker {
            docker_host: "unix:///tmp/athena-test-docker.sock".to_owned(),
            container_id: "container-a".to_owned(),
            ownership_label: "athena.attempt=test".to_owned(),
        },
        true,
    )
    .await;
}

#[tokio::test]
async fn terminal_outbox_restart_rebinds_to_the_new_attempt_capability() {
    for event in [
        attempt_event::Event::Failed(crate::failure_projection::known_attempt_failure(
            athena_core_control::FailureKind::Unavailable,
            "worker_exited",
            "worker exited",
            true,
        )),
        attempt_event::Event::Killed(AttemptKilled {
            reason: "endpoint_draining".into(),
            event_delivery_diagnostic: None,
        }),
    ] {
        assert_terminal_outbox_restart_rebinds(event).await;
    }
}

async fn assert_terminal_outbox_restart_rebinds(event: attempt_event::Event) {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let backend_id = Uuid::new_v4().to_string();
    journal
        .record_connection(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 8,
            transport_session_id: None,
            role: JournalEndpointRole::Runner,
        })
        .await
        .expect("connection");
    let event_id = Uuid::new_v4().to_string();
    persist_attempt_event_draft(
        &journal,
        &AttemptEventDraft {
            event_id: event_id.clone(),
            attempt: AttemptFence {
                execution_attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                dispatch_token: "old-generation-capability".to_owned(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
            event: event.clone(),
        },
    )
    .await
    .expect("persist terminal event");
    let recovered = journal.recover().await.expect("recover outbox");
    let local_attempts =
        merge_pending_event_attempts(Vec::new(), &recovered).expect("terminal attempt identity");
    assert_eq!(local_attempts.len(), 1);

    let fresh_capability = "fresh-generation-capability";
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        attempts: vec![AttemptReconcileAction {
            execution_attempt_id: attempt_id.clone(),
            dispatch_id: dispatch_id.clone(),
            disposition: AttemptReconcileDisposition::Continue.into(),
            reason: None,
            attempt_fence: Some(AttemptFence {
                execution_attempt_id: attempt_id,
                dispatch_id,
                dispatch_token: fresh_capability.to_owned(),
                compute_endpoint_backend_id: backend_id,
            }),
        }],
        commands: Vec::new(),
        replay_attempt_event_ids: vec![event_id],
    };
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal, application.clone(), terminal_rx);
    let (_, generated) = runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &local_attempts,
            &endpoint_id,
            8,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("terminal-only restart reconciliation");
    assert!(
        generated.is_empty(),
        "an existing terminal event owns settlement"
    );
    assert_eq!(
        runtime.journal.recover().await.unwrap().events.len(),
        1,
        "reconciliation cannot discard unacknowledged terminal evidence"
    );
    assert_eq!(application.recovered_cleanups.load(Ordering::Relaxed), 0);

    let frames = replay_frames(
        &SessionFence {
            compute_endpoint_id: endpoint_id,
            connection_generation: 8,
            transport_session_id: Uuid::new_v4().to_string(),
        },
        &plan,
        &recovered,
        false,
    )
    .expect("replay");
    let endpoint_session_request::Body::AttemptEvent(replayed) = &frames[0] else {
        panic!("expected replayed terminal event");
    };
    assert_eq!(replayed.event.as_ref(), Some(&event));
    assert_eq!(
        replayed.attempt.as_ref().expect("attempt").dispatch_token,
        fresh_capability
    );
}

#[tokio::test]
async fn killed_outbox_restart_replays_with_cancel_capability_until_ack() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let backend_id = Uuid::new_v4().to_string();
    let event_id = Uuid::new_v4().to_string();
    persist_attempt_event_draft(
        &journal,
        &AttemptEventDraft {
            event_id: event_id.clone(),
            attempt: AttemptFence {
                execution_attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                dispatch_token: "old-generation-capability".to_owned(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
            event: attempt_event::Event::Killed(AttemptKilled {
                reason: "server_cancelled".to_owned(),
                event_delivery_diagnostic: None,
            }),
        },
    )
    .await
    .expect("persist killed event");
    let mut recovered = journal.recover().await.expect("recover killed outbox");
    recovered.connection = Some(ConnectionFact {
        endpoint_id: endpoint_id.clone(),
        boot_id: Uuid::new_v4().to_string(),
        connection_generation: 9,
        transport_session_id: None,
        role: JournalEndpointRole::Runner,
    });
    recovered.resources.push(ManagedResource {
        resource_id: Uuid::new_v4().to_string(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
        },
        execution_generation: 9,
        identity: crate::journal::ManagedResourceIdentity::Process {
            pid: 42,
            process_start_id: "boot:42".to_owned(),
            process_group_id: 42,
        },
    });
    let local_attempts =
        merge_pending_event_attempts(Vec::new(), &recovered).expect("killed attempt identity");
    let callback_capability = "fresh-callback-only-capability";
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        attempts: vec![AttemptReconcileAction {
            execution_attempt_id: attempt_id.clone(),
            dispatch_id: dispatch_id.clone(),
            disposition: AttemptReconcileDisposition::Cancel.into(),
            reason: Some("attempt cancellation is durable".to_owned()),
            attempt_fence: Some(AttemptFence {
                execution_attempt_id: attempt_id,
                dispatch_id,
                dispatch_token: callback_capability.to_owned(),
                compute_endpoint_backend_id: backend_id,
            }),
        }],
        commands: Vec::new(),
        replay_attempt_event_ids: vec![event_id.clone()],
    };
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);

    runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &local_attempts,
            &endpoint_id,
            9,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("killed restart reconciliation");

    assert_eq!(application.recovered_cleanups.load(Ordering::Relaxed), 1);
    assert_eq!(
        journal
            .recover()
            .await
            .expect("outbox before ack")
            .events
            .len(),
        1,
        "reconciliation must not retire a durable killed callback"
    );
    let frames = replay_frames(
        &SessionFence {
            compute_endpoint_id: endpoint_id,
            connection_generation: 9,
            transport_session_id: Uuid::new_v4().to_string(),
        },
        &plan,
        &recovered,
        false,
    )
    .expect("killed replay");
    assert_eq!(frames.len(), 1);
    let endpoint_session_request::Body::AttemptEvent(replayed) = &frames[0] else {
        panic!("expected one replayed killed event");
    };
    assert_eq!(replayed.event_id, event_id);
    assert!(matches!(
        replayed.event,
        Some(attempt_event::Event::Killed(_))
    ));
    assert_eq!(
        replayed.attempt.as_ref().expect("attempt").dispatch_token,
        callback_capability
    );

    journal
        .acknowledge_event(event_id)
        .await
        .expect("server acknowledgement");
    assert!(
        journal
            .recover()
            .await
            .expect("outbox after ack")
            .events
            .is_empty(),
        "the exact server ACK is the deletion boundary"
    );
}

#[tokio::test]
async fn fresh_process_cancel_persists_one_killed_callback_then_cleans() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let backend_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: Uuid::new_v4().to_string(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
        },
        execution_generation: 10,
        identity: crate::journal::ManagedResourceIdentity::Process {
            pid: 42,
            process_start_id: "boot:42".to_owned(),
            process_group_id: 42,
        },
    };
    let recovered = RecoverySnapshot {
        connection: Some(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 10,
            transport_session_id: None,
            role: JournalEndpointRole::Runner,
        }),
        resources: vec![resource.clone()],
        ..RecoverySnapshot::default()
    };
    let local_attempts = vec![active_attempt_from_resource(&resource).unwrap()];
    let fresh_capability = "fresh-cancel-callback-capability";
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        attempts: vec![AttemptReconcileAction {
            execution_attempt_id: attempt_id,
            dispatch_id,
            disposition: AttemptReconcileDisposition::Cancel.into(),
            reason: Some("attempt cancellation is durable".to_owned()),
            attempt_fence: Some(AttemptFence {
                execution_attempt_id: local_attempts[0].execution_attempt_id.clone(),
                dispatch_id: local_attempts[0].dispatch_id.clone(),
                dispatch_token: fresh_capability.to_owned(),
                compute_endpoint_backend_id: backend_id,
            }),
        }],
        ..ReconcilePlan::default()
    };
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);

    let (_, generated) = runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &local_attempts,
            &endpoint_id,
            10,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("fresh cancellation recovery");

    assert_eq!(application.recovered_cleanups.load(Ordering::Relaxed), 1);
    assert_eq!(generated.len(), 1);
    assert!(matches!(
        generated[0].event,
        Some(attempt_event::Event::Killed(_))
    ));
    assert_eq!(
        generated[0]
            .attempt
            .as_ref()
            .expect("attempt")
            .dispatch_token,
        fresh_capability
    );
    let durable = journal.recover().await.expect("durable killed callback");
    assert_eq!(durable.events.len(), 1);
    assert_eq!(durable.events[0].event_id, generated[0].event_id);
}

#[tokio::test]
async fn fresh_cancel_persists_killed_before_recovered_cleanup_failure() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let backend_id = Uuid::new_v4().to_string();
    let resource = ManagedResource {
        resource_id: Uuid::new_v4().to_string(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: Uuid::new_v4().to_string(),
                node_id: "node-a".to_owned(),
                attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
        },
        execution_generation: 12,
        identity: crate::journal::ManagedResourceIdentity::Process {
            pid: 42,
            process_start_id: "boot:42".to_owned(),
            process_group_id: 42,
        },
    };
    let recovered = RecoverySnapshot {
        connection: Some(ConnectionFact {
            endpoint_id: endpoint_id.clone(),
            boot_id: Uuid::new_v4().to_string(),
            connection_generation: 12,
            transport_session_id: None,
            role: JournalEndpointRole::Runner,
        }),
        resources: vec![resource.clone()],
        ..RecoverySnapshot::default()
    };
    let local_attempts = vec![active_attempt_from_resource(&resource).unwrap()];
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        attempts: vec![AttemptReconcileAction {
            execution_attempt_id: attempt_id,
            dispatch_id,
            disposition: AttemptReconcileDisposition::Cancel.into(),
            reason: Some("attempt cancellation is durable".to_owned()),
            attempt_fence: Some(AttemptFence {
                execution_attempt_id: local_attempts[0].execution_attempt_id.clone(),
                dispatch_id: local_attempts[0].dispatch_id.clone(),
                dispatch_token: "fresh-cancel-before-cleanup".to_owned(),
                compute_endpoint_backend_id: backend_id,
            }),
        }],
        ..ReconcilePlan::default()
    };
    let application = Arc::new(RecoveryRecordingApplication {
        cleanup_fails: AtomicBool::new(true),
        ..RecoveryRecordingApplication::default()
    });
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);

    runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &local_attempts,
            &endpoint_id,
            12,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect_err("injected cleanup failure");

    assert_eq!(application.recovered_cleanups.load(Ordering::Relaxed), 1);
    let durable = journal
        .recover()
        .await
        .expect("killed callback survived cleanup failure");
    assert_eq!(durable.events.len(), 1);
    let killed =
        AttemptEvent::decode(durable.events[0].event_bytes.as_slice()).expect("typed killed event");
    assert!(matches!(
        killed.event,
        Some(attempt_event::Event::Killed(_))
    ));
}

#[tokio::test]
async fn cancellation_preserves_pending_failed_telemetry() {
    assert_cancellation_preserves_pending_telemetry(false).await;
}

#[tokio::test]
async fn cancellation_preserves_pending_completed_telemetry() {
    assert_cancellation_preserves_pending_telemetry(true).await;
}

async fn assert_cancellation_preserves_pending_telemetry(completed: bool) {
    let diagnostic = athena_proto::runtime::block::v1::EventDeliveryDiagnostic {
        unconfirmed_count: 2,
        first_event_id: "first-missing-event".into(),
        last_event_id: "last-missing-event".into(),
        last_error: "UNAVAILABLE: stream closed".into(),
    };
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let endpoint_id = Uuid::new_v4().to_string();
    let attempt_id = Uuid::new_v4().to_string();
    let dispatch_id = Uuid::new_v4().to_string();
    let backend_id = Uuid::new_v4().to_string();
    let stale_event_id = Uuid::new_v4().to_string();
    persist_attempt_event_draft(
        &journal,
        &AttemptEventDraft {
            event_id: stale_event_id.clone(),
            attempt: AttemptFence {
                execution_attempt_id: attempt_id.clone(),
                dispatch_id: dispatch_id.clone(),
                dispatch_token: "old-running-capability".to_owned(),
                compute_endpoint_backend_id: backend_id.clone(),
            },
            event: if completed {
                attempt_event::Event::Completed(
                    athena_proto::runtime::endpoint::v1::AttemptCompleted {
                        completion: Some(Default::default()),
                        event_delivery_diagnostic: Some(diagnostic.clone()),
                    },
                )
            } else {
                let mut failed = crate::failure_projection::known_attempt_failure(
                    athena_core_control::FailureKind::Unavailable,
                    "worker_exited",
                    "worker exited while disconnected",
                    true,
                );
                failed.event_delivery_diagnostic = Some(diagnostic.clone());
                attempt_event::Event::Failed(failed)
            },
        },
    )
    .await
    .expect("persist stale terminal event");
    let mut recovered = journal.recover().await.expect("recover stale terminal");
    recovered.connection = Some(ConnectionFact {
        endpoint_id: endpoint_id.clone(),
        boot_id: Uuid::new_v4().to_string(),
        connection_generation: 11,
        transport_session_id: None,
        role: JournalEndpointRole::Runner,
    });
    let local_attempts =
        merge_pending_event_attempts(Vec::new(), &recovered).expect("terminal attempt identity");
    let fresh_capability = "fresh-killing-capability";
    let plan = ReconcilePlan {
        reconciliation_id: Uuid::new_v4().to_string(),
        snapshot_id: Uuid::new_v4().to_string(),
        attempts: vec![AttemptReconcileAction {
            execution_attempt_id: attempt_id,
            dispatch_id,
            disposition: AttemptReconcileDisposition::Cancel.into(),
            reason: Some("attempt cancellation is durable".to_owned()),
            attempt_fence: Some(AttemptFence {
                execution_attempt_id: local_attempts[0].execution_attempt_id.clone(),
                dispatch_id: local_attempts[0].dispatch_id.clone(),
                dispatch_token: fresh_capability.to_owned(),
                compute_endpoint_backend_id: backend_id,
            }),
        }],
        replay_attempt_event_ids: vec![stale_event_id],
        ..ReconcilePlan::default()
    };
    let application = Arc::new(RecoveryRecordingApplication::default());
    let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), application, terminal_rx);

    let (_, generated) = runtime
        .apply_reconciliation(
            &plan,
            &recovered,
            &local_attempts,
            &endpoint_id,
            11,
            AttemptRecoveryMode::FreshProcess,
        )
        .await
        .expect("cancellation wins terminal race");

    assert_eq!(generated.len(), 1);
    assert!(matches!(
        generated[0].event.as_ref(),
        Some(attempt_event::Event::Killed(_))
    ));
    assert_eq!(
        generated[0]
            .attempt
            .as_ref()
            .expect("attempt")
            .dispatch_token,
        fresh_capability
    );
    assert!(
        replay_frames(
            &SessionFence {
                compute_endpoint_id: endpoint_id,
                connection_generation: 11,
                transport_session_id: Uuid::new_v4().to_string(),
            },
            &plan,
            &recovered,
            false,
        )
        .expect("filtered replay")
        .is_empty(),
        "Cancel must suppress the stale Failed callback"
    );
    let durable = journal.recover().await.expect("canonical killed callback");
    assert_eq!(durable.events.len(), 1);
    assert_eq!(durable.events[0].event_id, generated[0].event_id);
    let killed = AttemptEvent::decode(durable.events[0].event_bytes.as_slice()).unwrap();
    assert_eq!(
        killed.event.as_ref().unwrap().event_delivery_diagnostic(),
        Some(&diagnostic)
    );
    let replay_plan = ReconcilePlan {
        replay_attempt_event_ids: vec![killed.event_id.clone()],
        attempts: plan.attempts.clone(),
        ..Default::default()
    };
    let frames = replay_frames(&SessionFence::default(), &replay_plan, &durable, false).unwrap();
    let endpoint_session_request::Body::AttemptEvent(replayed) = &frames[0] else {
        panic!("expected terminal replay");
    };
    assert_eq!(replayed.event, killed.event);
    // External orchestrators (Kubernetes) send empty active_attempts and replay
    // unacked events directly without local attempt reconciliation actions.
    let k8s_plan = ReconcilePlan {
        replay_attempt_event_ids: vec![killed.event_id.clone()],
        attempts: Vec::new(),
        ..Default::default()
    };
    let k8s_frames = replay_frames(&SessionFence::default(), &k8s_plan, &durable, true)
        .expect("external orchestrator replay must not fail on empty attempt actions");
    assert_eq!(k8s_frames.len(), 1);
}

#[tokio::test]
async fn drain_progress_waits_for_result_and_terminal_event_acks() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    journal
        .accept_command("command-1", "digest-1", "endpoint-1", 1)
        .await
        .expect("accept");
    journal
        .mark_command_running("command-1")
        .await
        .expect("running");
    journal
        .complete_command("command-1", "result-1", b"result-payload".to_vec())
        .await
        .expect("complete");
    journal
        .enqueue_event(
            "event-1",
            "digest-1",
            "attempt_completed",
            "attempt-1",
            b"event-payload".to_vec(),
        )
        .await
        .expect("event");
    let (_event_tx, event_rx) = watch::channel(Ok(()));
    let runtime = EndpointRuntime::new(journal.clone(), Arc::new(IdleApplication), event_rx);

    let progress = runtime.drain_progress(false).await.expect("progress");
    assert_eq!(progress.commands, 1);
    assert_eq!(progress.events, 1);
    assert!(!progress.is_complete());

    journal
        .acknowledge_command("command-1", "result-1")
        .await
        .expect("command ACK");
    journal
        .acknowledge_event("event-1")
        .await
        .expect("event ACK");
    assert!(runtime
        .drain_progress(false)
        .await
        .expect("drained")
        .is_complete());
}

#[tokio::test(start_paused = true)]
async fn transport_close_uses_the_existing_drain_deadline() {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let result = await_transport_close(
        deadline,
        std::future::pending::<Result<(), EndpointTransportError>>(),
    )
    .await;

    assert!(matches!(
        result,
        Err(EndpointRuntimeError::DrainIncomplete(message))
            if message == "gateway session cleanup remained pending"
    ));
}

#[tokio::test]
async fn attempt_callback_is_durable_before_a_transport_fence_exists() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let journal = EndpointJournal::open(directory.path()).expect("journal");
    let draft = AttemptEventDraft {
        event_id: Uuid::new_v4().to_string(),
        attempt: AttemptFence {
            execution_attempt_id: Uuid::new_v4().to_string(),
            dispatch_id: "dispatch-a".to_owned(),
            dispatch_token: "capability-a".to_owned(),
            compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        },
        event: attempt_event::Event::Failed(crate::failure_projection::known_attempt_failure(
            athena_core_control::FailureKind::Unavailable,
            "worker_failed",
            "worker exited",
            true,
        )),
    };

    let persisted = persist_attempt_event_draft(&journal, &draft)
        .await
        .expect("persist callback");
    assert!(persisted.fence.is_none());
    let recovered = journal.recover().await.expect("recover callback");
    assert_eq!(recovered.events.len(), 1);
    let decoded = AttemptEvent::decode(recovered.events[0].event_bytes.as_slice()).expect("event");
    assert!(decoded.fence.is_none());
    assert_eq!(decoded.event_id, draft.event_id);
    assert_eq!(decoded.attempt, Some(draft.attempt));
}
