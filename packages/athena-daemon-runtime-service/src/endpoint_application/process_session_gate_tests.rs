use super::*;

async fn run_gated_wrapper(command: &str, approve: bool) -> std::process::ExitStatus {
    let (mut launch_gate, child_gate) = UnixStream::pair().expect("create process start gate");
    let child_gate_fd = child_gate.as_raw_fd();
    let daemon_pid = std::process::id();
    let mut process = Command::new("/bin/sh");
    process
        .args(["-c", PROCESS_START_WRAPPER, "athena-process-session"])
        .arg("/bin/sh")
        .arg(command)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    unsafe {
        process.pre_exec(move || configure_process_child(child_gate_fd, daemon_pid, None));
    }
    let mut child = process.spawn().expect("spawn gated process");
    drop(child_gate);
    if approve {
        launch_gate
            .write_all(b"1\n")
            .expect("approve gated process");
    }
    drop(launch_gate);

    tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .expect("gated process timed out")
        .expect("wait for gated process")
}

#[tokio::test]
async fn process_start_gate_eof_never_runs_payload() {
    let status = run_gated_wrapper("exit 0", false).await;

    assert_eq!(status.code(), Some(126));
}

#[tokio::test]
async fn process_start_gate_is_closed_before_payload_executes() {
    // `/proc/self/fd` is the portable Linux-side observation for this
    // descriptor: probing the closed descriptor through shell redirection is
    // interpreted differently by the shells used on CI and macOS, while the
    // proc entry is absent exactly when the wrapper closed fd 3.
    let command = if cfg!(target_os = "linux") {
        "test ! -e /proc/self/fd/3"
    } else {
        "if : <&3 2>/dev/null; then exit 97; else exit 0; fi"
    };
    let status = run_gated_wrapper(command, true).await;

    assert!(status.success(), "payload status: {status:?}");
}
