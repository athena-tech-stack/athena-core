use super::*;
use std::os::unix::fs::PermissionsExt;

fn command(id: Uuid, cmd: &str, tty: bool) -> StartProcessSessionCommand {
    StartProcessSessionCommand {
        materialization: None,
        process_session_id: id.to_string(),
        cmd: cmd.to_string(),
        workdir: None,
        tty,
        yield_time_ms: 250,
    }
}

#[test]
fn collection_cap_keeps_equal_head_and_tail_edges() {
    let mut output = CollectedOutput::default();
    let input = [
        vec![b'h'; OUTPUT_EDGE_BYTES],
        vec![b'm'; OUTPUT_EDGE_BYTES],
        vec![b't'; OUTPUT_EDGE_BYTES],
    ]
    .concat();
    output.append(&input);

    let (projected, original, omitted, truncated) = output.drain_projection();

    assert!(truncated);
    assert_eq!(original, input.len() as u64);
    assert_eq!(projected.len(), MAX_COLLECTED_OUTPUT_BYTES);
    assert_eq!(omitted, OUTPUT_EDGE_BYTES as u64);
    assert!(projected[..OUTPUT_EDGE_BYTES]
        .iter()
        .all(|byte| *byte == b'h'));
    assert!(projected[OUTPUT_EDGE_BYTES..]
        .iter()
        .all(|byte| *byte == b't'));
}

#[test]
fn command_shell_prefers_an_executable_endpoint_shell() {
    let root = tempfile::tempdir().expect("temporary shell root");
    let shell = root.path().join("custom-sh");
    std::fs::write(&shell, "#!/bin/sh\n").expect("write shell executable");
    let mut permissions = std::fs::metadata(&shell)
        .expect("shell metadata")
        .permissions();
    permissions.set_mode(0o700);
    std::fs::set_permissions(&shell, permissions).expect("make shell executable");

    assert_eq!(resolve_command_shell(Some(shell.as_os_str()), None), shell);
}

#[test]
fn command_shell_rejects_non_posix_agent_shells() {
    let root = tempfile::tempdir().expect("temporary shell root");
    let fish = root.path().join("fish");
    std::fs::write(&fish, "#!/bin/sh\n").expect("write shell executable");
    let mut permissions = std::fs::metadata(&fish)
        .expect("shell metadata")
        .permissions();
    permissions.set_mode(0o700);
    std::fs::set_permissions(&fish, permissions).expect("make shell executable");

    assert_ne!(resolve_command_shell(Some(fish.as_os_str()), None), fish);
}

#[test]
fn process_start_wrapper_invokes_the_selected_shell_without_login_startup() {
    assert!(PROCESS_START_WRAPPER.contains("exec \"$1\" -c \"$2\""));
    assert!(!PROCESS_START_WRAPPER.contains(" -l"));
}

#[tokio::test]
async fn short_command_with_early_output_completes_before_handoff() {
    let root = tempfile::tempdir().expect("temporary process root");
    let manager = ProcessSessionManager::default();
    let id = Uuid::new_v4();

    let result = manager
        .start(
            root.path(),
            &id.to_string(),
            command(id, "printf ready; sleep 0.05", false),
        )
        .await
        .expect("run short process session");

    assert_eq!(
        ProcessSessionPhase::try_from(result.phase),
        Ok(ProcessSessionPhase::Exited)
    );
    assert_eq!(result.exit_code, Some(0));
    assert_eq!(result.output, b"ready");
}

#[tokio::test]
async fn pipe_session_accepts_input_and_can_be_polled_to_exit() {
    let root = tempfile::tempdir().expect("temporary process root");
    let manager = ProcessSessionManager::default();
    let id = Uuid::new_v4();
    let started = manager
        .start(
            root.path(),
            &id.to_string(),
            command(id, "IFS= read -r line; printf 'got:%s' \"$line\"", false),
        )
        .await
        .expect("start process session");
    assert_eq!(started.process_session_id, id.to_string());
    assert_eq!(
        ProcessSessionPhase::try_from(started.phase),
        Ok(ProcessSessionPhase::Running)
    );

    let mut observed = manager
        .interact(
            &id.to_string(),
            &id.to_string(),
            Some(b"hello\n"),
            1_000,
            &CancellationToken::new(),
        )
        .await
        .expect("write process input");
    let mut output = std::mem::take(&mut observed.output);
    for _ in 0..10 {
        if matches!(
            ProcessSessionPhase::try_from(observed.phase),
            Ok(ProcessSessionPhase::Exited)
        ) {
            break;
        }
        observed = manager
            .interact(
                &id.to_string(),
                &id.to_string(),
                None,
                250,
                &CancellationToken::new(),
            )
            .await
            .expect("poll process session");
        output.extend_from_slice(&std::mem::take(&mut observed.output));
    }
    assert_eq!(
        ProcessSessionPhase::try_from(observed.phase),
        Ok(ProcessSessionPhase::Exited)
    );
    assert_eq!(observed.exit_code, Some(0));
    assert_eq!(output, b"got:hello");
}

#[tokio::test]
async fn tty_session_accepts_input_and_reports_its_terminal_mode() {
    let root = tempfile::tempdir().expect("temporary process root");
    let manager = ProcessSessionManager::default();
    let id = Uuid::new_v4();
    let started = manager
        .start(
            root.path(),
            &id.to_string(),
            command(id, "IFS= read -r line; printf 'tty:%s' \"$line\"", true),
        )
        .await
        .expect("start tty process session");
    assert!(started.tty);
    assert_eq!(
        ProcessSessionPhase::try_from(started.phase),
        Ok(ProcessSessionPhase::Running)
    );

    let mut observed = manager
        .interact(
            &id.to_string(),
            &id.to_string(),
            Some(b"hello\n"),
            1_000,
            &CancellationToken::new(),
        )
        .await
        .expect("write tty process input");
    let mut output = std::mem::take(&mut observed.output);
    for _ in 0..10 {
        if matches!(
            ProcessSessionPhase::try_from(observed.phase),
            Ok(ProcessSessionPhase::Exited)
        ) && output
            .windows(b"tty:hello".len())
            .any(|window| window == b"tty:hello")
        {
            break;
        }
        tokio::task::yield_now().await;
        observed = manager
            .interact(
                &id.to_string(),
                &id.to_string(),
                None,
                250,
                &CancellationToken::new(),
            )
            .await
            .expect("poll tty process session");
        output.extend_from_slice(&std::mem::take(&mut observed.output));
    }

    assert_eq!(
        ProcessSessionPhase::try_from(observed.phase),
        Ok(ProcessSessionPhase::Exited)
    );
    assert_eq!(observed.exit_code, Some(0));
    assert!(observed.tty);
    assert!(output
        .windows(b"tty:hello".len())
        .any(|window| window == b"tty:hello"));
}

#[tokio::test]
async fn termination_kills_the_process_group_and_marks_the_session() {
    let root = tempfile::tempdir().expect("temporary process root");
    let manager = ProcessSessionManager::default();
    let id = Uuid::new_v4();
    let started = manager
        .start(root.path(), &id.to_string(), command(id, "sleep 30", false))
        .await
        .expect("start long process session");
    assert_eq!(
        ProcessSessionPhase::try_from(started.phase),
        Ok(ProcessSessionPhase::Running)
    );

    let terminated = manager
        .terminate(&id.to_string(), &id.to_string())
        .await
        .expect("terminate process session");
    assert_eq!(
        ProcessSessionPhase::try_from(terminated.phase),
        Ok(ProcessSessionPhase::Terminated)
    );
}

#[tokio::test]
async fn journal_failure_certainty_follows_process_dispatch_and_polling() {
    let root = tempfile::tempdir().unwrap();
    let state = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(state.path()).unwrap();
    let database =
        rusqlite::Connection::open(state.path().join("endpoint-journal.sqlite3")).unwrap();
    let manager = ProcessSessionManager::with_journal(journal);
    database
        .execute_batch(
            "CREATE TRIGGER reject_start BEFORE INSERT ON process_sessions
         BEGIN SELECT RAISE(FAIL, 'injected journal failure'); END;",
        )
        .unwrap();
    let id = Uuid::new_v4();
    let before_dispatch = manager
        .start(
            root.path(),
            &id.to_string(),
            command(id, "touch should-not-run", false),
        )
        .await
        .unwrap_err();
    assert_eq!(before_dispatch.certainty, FailureCertainty::Known);
    assert!(!root.path().join("should-not-run").exists());
    database.execute_batch("DROP TRIGGER reject_start").unwrap();

    let id = Uuid::new_v4();
    manager
        .start(root.path(), &id.to_string(), command(id, "sleep 30", false))
        .await
        .unwrap();
    database
        .execute_batch(
            "CREATE TRIGGER reject_terminal BEFORE UPDATE ON process_sessions
         WHEN NEW.state IN ('exited', 'terminated')
         BEGIN SELECT RAISE(FAIL, 'injected journal failure'); END;",
        )
        .unwrap();
    let after_dispatch = manager
        .terminate(&id.to_string(), &Uuid::new_v4().to_string())
        .await
        .unwrap_err();
    assert_eq!(after_dispatch.code, "process_session_journal_failed");
    assert_eq!(after_dispatch.certainty, FailureCertainty::Unknown);

    let poll = manager
        .interact(
            &id.to_string(),
            &Uuid::new_v4().to_string(),
            None,
            250,
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(poll.code, after_dispatch.code);
    assert_eq!(poll.retryable, after_dispatch.retryable);
    assert_eq!(poll.certainty, FailureCertainty::Known);
    database
        .execute_batch("DROP TRIGGER reject_terminal")
        .unwrap();
    let observed = manager
        .interact(
            &id.to_string(),
            &Uuid::new_v4().to_string(),
            None,
            250,
            &CancellationToken::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        ProcessSessionPhase::try_from(observed.phase),
        Ok(ProcessSessionPhase::Terminated)
    );
}

#[tokio::test]
async fn cancelling_an_interaction_preserves_the_handed_off_process() {
    let root = tempfile::tempdir().expect("temporary process root");
    let manager = ProcessSessionManager::default();
    let id = Uuid::new_v4();
    let started = manager
        .start(root.path(), &id.to_string(), command(id, "sleep 30", false))
        .await
        .expect("start long process session");
    assert_eq!(
        ProcessSessionPhase::try_from(started.phase),
        Ok(ProcessSessionPhase::Running)
    );

    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let error = manager
        .interact(
            &id.to_string(),
            &Uuid::new_v4().to_string(),
            None,
            30_000,
            &cancellation,
        )
        .await
        .expect_err("cancelled interaction must stop waiting");
    assert_eq!(error.code, "process_session_interaction_cancelled");
    assert_eq!(error.certainty, FailureCertainty::Known);

    let observed = manager
        .interact(
            &id.to_string(),
            &Uuid::new_v4().to_string(),
            None,
            250,
            &CancellationToken::new(),
        )
        .await
        .expect("process remains addressable after interaction cancellation");
    assert_eq!(
        ProcessSessionPhase::try_from(observed.phase),
        Ok(ProcessSessionPhase::Running)
    );

    manager
        .terminate(&id.to_string(), &Uuid::new_v4().to_string())
        .await
        .expect("clean up process session");
}

#[tokio::test]
async fn termination_before_start_registration_prevents_command_execution() {
    let root = tempfile::tempdir().expect("temporary process root");
    let manager = ProcessSessionManager::default();
    let id = Uuid::new_v4();
    let terminated = manager
        .terminate(&id.to_string(), &Uuid::new_v4().to_string())
        .await
        .expect("record pre-registration termination");
    assert_eq!(
        ProcessSessionPhase::try_from(terminated.phase),
        Ok(ProcessSessionPhase::Lost)
    );

    let result = manager
        .start(
            root.path(),
            &id.to_string(),
            command(id, "touch should-not-exist", false),
        )
        .await
        .expect("preempted start has a typed terminal result");

    assert_eq!(
        ProcessSessionPhase::try_from(result.phase),
        Ok(ProcessSessionPhase::Terminated)
    );
    assert!(!root.path().join("should-not-exist").exists());
}

#[tokio::test]
async fn restart_reconciliation_reaps_a_verified_surviving_process() {
    let root = tempfile::tempdir().expect("temporary process root");
    let state = tempfile::tempdir().expect("temporary endpoint state");
    let journal = EndpointJournal::open(state.path()).expect("endpoint journal");
    let manager = ProcessSessionManager::with_journal(journal.clone());
    let id = Uuid::new_v4();
    let started = manager
        .start(root.path(), &id.to_string(), command(id, "sleep 30", false))
        .await
        .expect("start journaled process session");
    assert_eq!(
        ProcessSessionPhase::try_from(started.phase),
        Ok(ProcessSessionPhase::Running)
    );
    let session = manager
        .sessions
        .lock()
        .expect("process session lock poisoned")
        .get(&id.to_string())
        .cloned()
        .expect("live process handle");

    let restarted = ProcessSessionManager::with_journal(journal);
    restarted
        .reconcile_recovered()
        .await
        .expect("reconcile journaled survivor");
    session.wait_for_terminal(Duration::from_secs(5)).await;

    assert!(!matches!(
        *session.status.lock().await,
        ProcessStatus::Running
    ));
    let raw_pid = i32::try_from(session.pid).expect("test pid fits i32");
    // SAFETY: signal zero only observes whether the exact reaped child PID
    // still exists; it delivers no signal.
    assert_eq!(unsafe { libc::kill(raw_pid, 0) }, -1);
}

#[tokio::test]
async fn acknowledged_terminal_projection_cleanup_is_idempotent_and_durable() {
    let state = tempfile::tempdir().expect("temporary endpoint state");
    let journal = EndpointJournal::open(state.path()).expect("endpoint journal");
    let process_session_id = Uuid::new_v4().to_string();
    let terminal_command_id = Uuid::new_v4().to_string();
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
            Some(terminal_command_id.clone()),
        )
        .await
        .expect("record terminal projection");

    let restarted = ProcessSessionManager::with_journal(journal.clone());
    restarted
        .reconcile_recovered()
        .await
        .expect("recover unacknowledged terminal projection");
    restarted
        .command_result_acknowledged(&Uuid::new_v4().to_string())
        .await
        .expect("unrelated acknowledgement is harmless");
    assert_eq!(
        journal
            .recover()
            .await
            .expect("unacknowledged projection remains replayable")
            .process_sessions
            .len(),
        1
    );

    restarted
        .command_result_acknowledged(&terminal_command_id)
        .await
        .expect("acknowledged projection cleanup");
    restarted
        .command_result_acknowledged(&terminal_command_id)
        .await
        .expect("acknowledged projection cleanup replay");
    assert!(journal
        .recover()
        .await
        .expect("acknowledged projection retired")
        .process_sessions
        .is_empty());
}

#[tokio::test]
async fn a_daemon_without_the_handle_reports_the_durable_route_as_lost() {
    let manager = ProcessSessionManager::default();
    let id = Uuid::new_v4();

    let result = manager
        .interact(
            &id.to_string(),
            &id.to_string(),
            None,
            250,
            &CancellationToken::new(),
        )
        .await
        .expect("unknown process sessions project a lost result");

    assert_eq!(
        ProcessSessionPhase::try_from(result.phase),
        Ok(ProcessSessionPhase::Lost)
    );
}
