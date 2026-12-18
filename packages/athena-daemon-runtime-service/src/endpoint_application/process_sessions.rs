use std::{
    collections::BTreeMap,
    env,
    ffi::OsStr,
    fs::File,
    io::{self, Write},
    os::fd::AsRawFd,
    os::unix::fs::PermissionsExt,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    process::Stdio,
    sync::atomic::{AtomicBool, Ordering},
    sync::{Arc, Mutex as StdMutex},
    time::{Duration, Instant},
};

use athena_core_control::{FailureCertainty, FailureKind};
use athena_proto::runtime::endpoint::v1::{
    ProcessSessionPhase, ProcessSessionResult, StartProcessSessionCommand,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::{ChildStdin, Command},
    sync::{Mutex, Notify},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{repository_tools::resolve_tool_path, ApplicationResult, EndpointApplicationError};
use crate::{
    journal::{EndpointJournal, EndpointProcessSession},
    process_environment::user_code_process_environment,
};

#[path = "process_child.rs"]
mod process_child;
use process_child::configure_process_child;

#[cfg(test)]
#[path = "process_session_gate_tests.rs"]
mod process_session_gate_tests;

const MAX_COMMAND_BYTES: usize = 256 * 1024;
const MAX_COLLECTED_OUTPUT_BYTES: usize = 1024 * 1024;
const OUTPUT_EDGE_BYTES: usize = MAX_COLLECTED_OUTPUT_BYTES / 2;
const CANCELLED_START_RETENTION: Duration = Duration::from_secs(300);
const PROCESS_START_WRAPPER: &str =
    "IFS= read -r _athena_gate <&3 || exit 126; exec 3<&-; exec \"$1\" -c \"$2\"";

#[derive(Clone)]
pub(super) struct ProcessSessionManager {
    sessions: Arc<StdMutex<BTreeMap<String, Arc<ProcessSession>>>>,
    cancelled_starts: Arc<StdMutex<BTreeMap<String, Instant>>>,
    terminal_acknowledgements: Arc<Mutex<BTreeMap<String, String>>>,
    journal: Option<EndpointJournal>,
}

struct ProcessSession {
    pid: u32,
    process_start_id: String,
    process_group_id: i32,
    tty: bool,
    input: Mutex<Option<ProcessInput>>,
    status: Mutex<ProcessStatus>,
    termination_requested: AtomicBool,
    terminal_projection_command_id: Mutex<Option<String>>,
    output: Mutex<CollectedOutput>,
    changed: Notify,
}

enum ProcessInput {
    Pipe(ChildStdin),
    Tty(tokio::fs::File),
}

#[derive(Clone, Copy)]
enum ProcessStatus {
    Running,
    Exited(i32),
    Terminated,
}

#[derive(Clone, Default)]
struct CollectedOutput {
    head: Vec<u8>,
    tail: Vec<u8>,
    original_bytes: u64,
    truncated: bool,
}

impl CollectedOutput {
    fn append(&mut self, bytes: &[u8]) {
        self.original_bytes = self
            .original_bytes
            .saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        if !self.truncated {
            self.head.extend_from_slice(bytes);
            if self.head.len() <= MAX_COLLECTED_OUTPUT_BYTES {
                return;
            }
            let all = std::mem::take(&mut self.head);
            self.head.extend_from_slice(&all[..OUTPUT_EDGE_BYTES]);
            self.tail
                .extend_from_slice(&all[all.len().saturating_sub(OUTPUT_EDGE_BYTES)..]);
            self.truncated = true;
            return;
        }
        self.tail.extend_from_slice(bytes);
        if self.tail.len() > OUTPUT_EDGE_BYTES {
            self.tail
                .drain(..self.tail.len().saturating_sub(OUTPUT_EDGE_BYTES));
        }
    }

    fn drain_projection(&mut self) -> (Vec<u8>, u64, u64, bool) {
        let original = self.original_bytes;
        let truncated = self.truncated;
        let mut output = std::mem::take(&mut self.head);
        output.extend_from_slice(&self.tail);
        let omitted = original.saturating_sub(u64::try_from(output.len()).unwrap_or(u64::MAX));
        *self = Self::default();
        (output, original, omitted, truncated)
    }

    fn projection(&self) -> (Vec<u8>, u64, u64, bool) {
        let mut output = self.head.clone();
        output.extend_from_slice(&self.tail);
        let omitted = self
            .original_bytes
            .saturating_sub(u64::try_from(output.len()).unwrap_or(u64::MAX));
        (output, self.original_bytes, omitted, self.truncated)
    }

    fn recovered(row: &EndpointProcessSession) -> Self {
        Self {
            head: row.final_output.clone(),
            tail: Vec::new(),
            original_bytes: row.original_output_bytes,
            truncated: row.truncated,
        }
    }

    fn has_output(&self) -> bool {
        self.original_bytes > 0
    }
}

impl Default for ProcessSessionManager {
    fn default() -> Self {
        Self {
            sessions: Arc::new(StdMutex::new(BTreeMap::new())),
            cancelled_starts: Arc::new(StdMutex::new(BTreeMap::new())),
            terminal_acknowledgements: Arc::new(Mutex::new(BTreeMap::new())),
            journal: None,
        }
    }
}

struct SessionSnapshot {
    result: ProcessSessionResult,
    terminal_command_id: Option<String>,
}

impl ProcessSessionManager {
    pub(super) fn with_journal(journal: EndpointJournal) -> Self {
        Self {
            journal: Some(journal),
            ..Self::default()
        }
    }

    fn take_cancelled_start(&self, process_session_id: &str) -> bool {
        let now = Instant::now();
        let mut cancelled = self
            .cancelled_starts
            .lock()
            .expect("cancelled process start lock poisoned");
        cancelled.retain(|_, recorded| now.duration_since(*recorded) < CANCELLED_START_RETENTION);
        cancelled.remove(process_session_id).is_some()
    }

    /// Reconcile endpoint-local process ownership before the new daemon
    /// accepts commands. Verified survivors are reaped; terminal output that
    /// has not yet been projected is restored for one final poll.
    pub(super) async fn reconcile_recovered(&self) -> ApplicationResult<()> {
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        let recovered = journal
            .recover()
            .await
            .map_err(|error| journal_error(error, FailureCertainty::Known))?;
        for row in recovered.process_sessions {
            match row.state.as_str() {
                "running" => {
                    if let (Some(pid), Some(process_start_id), Some(process_group_id)) = (
                        row.pid,
                        row.process_start_id.as_deref(),
                        row.process_group_id,
                    ) {
                        match crate::lifecycle::validate_process_identity_or_absent(
                            pid,
                            process_start_id,
                            process_group_id,
                        )
                        .await
                        {
                            Ok(()) => terminate_process_group(process_group_id),
                            Err(error) => tracing::warn!(
                                process_session_id = %row.process_session_id,
                                %error,
                                "recovered process identity was stale; refusing to signal it"
                            ),
                        }
                    }
                    journal
                        .forget_process_session(row.process_session_id)
                        .await
                        .map_err(|error| journal_error(error, FailureCertainty::Unknown))?;
                }
                "exited" | "terminated" if row.terminal_command_id.is_none() => {
                    let status = if row.state == "terminated" {
                        ProcessStatus::Terminated
                    } else {
                        ProcessStatus::Exited(row.exit_code.unwrap_or(-1))
                    };
                    let output = CollectedOutput::recovered(&row);
                    let session = Arc::new(ProcessSession {
                        pid: row.pid.unwrap_or_default(),
                        process_start_id: row.process_start_id.unwrap_or_default(),
                        process_group_id: row.process_group_id.unwrap_or_default(),
                        tty: row.tty,
                        input: Mutex::new(None),
                        status: Mutex::new(status),
                        termination_requested: AtomicBool::new(row.state == "terminated"),
                        terminal_projection_command_id: Mutex::new(None),
                        output: Mutex::new(output),
                        changed: Notify::new(),
                    });
                    self.sessions
                        .lock()
                        .expect("process session lock poisoned")
                        .insert(row.process_session_id, session);
                }
                "exited" | "terminated" => {
                    if let Some(command_id) = row.terminal_command_id {
                        self.terminal_acknowledgements
                            .lock()
                            .await
                            .insert(command_id, row.process_session_id);
                    }
                }
                // A previous process could not have retained a safe live
                // handle without a complete birth identity. The control plane
                // resolves old `starting` rows to outcome_unknown and an exact
                // future poll observes `lost`.
                "starting" | "outcome_unknown" | "lost" => {
                    journal
                        .forget_process_session(row.process_session_id)
                        .await
                        .map_err(|error| journal_error(error, FailureCertainty::Unknown))?;
                }
                state => {
                    return Err(EndpointApplicationError::known_internal(
                        "process_session_journal_invalid",
                        format!("process session journal has invalid state {state}"),
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn command_result_acknowledged(
        &self,
        command_id: &str,
    ) -> ApplicationResult<()> {
        let process_session_id = self
            .terminal_acknowledgements
            .lock()
            .await
            .get(command_id)
            .cloned();
        if let Some(process_session_id) = process_session_id {
            if let Some(journal) = &self.journal {
                journal
                    .forget_process_session(&process_session_id)
                    .await
                    .map_err(|error| journal_error(error, FailureCertainty::Unknown))?;
            }
            let mut acknowledgements = self.terminal_acknowledgements.lock().await;
            if acknowledgements.get(command_id) == Some(&process_session_id) {
                acknowledgements.remove(command_id);
            }
            self.sessions
                .lock()
                .expect("process session lock poisoned")
                .remove(&process_session_id);
        }
        Ok(())
    }

    async fn snapshot_session(
        &self,
        session: &Arc<ProcessSession>,
        process_session_id: &str,
        command_id: &str,
        certainty: FailureCertainty,
    ) -> ApplicationResult<ProcessSessionResult> {
        let snapshot = session
            .snapshot(
                process_session_id,
                command_id,
                self.journal.as_ref(),
                certainty,
            )
            .await?;
        if let Some(terminal_command_id) = snapshot.terminal_command_id {
            self.terminal_acknowledgements
                .lock()
                .await
                .insert(terminal_command_id, process_session_id.to_string());
        }
        Ok(snapshot.result)
    }

    pub(super) async fn terminate_all(&self) {
        let sessions = self
            .sessions
            .lock()
            .expect("process session lock poisoned")
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for session in sessions {
            let status = session.status.lock().await;
            if matches!(*status, ProcessStatus::Running) {
                session.termination_requested.store(true, Ordering::Release);
                terminate_process_group(session.process_group_id);
            }
            drop(status);
            session.input.lock().await.take();
            session.changed.notify_waiters();
        }
    }

    pub(super) async fn start(
        &self,
        root: &Path,
        command_id: &str,
        command: StartProcessSessionCommand,
    ) -> ApplicationResult<ProcessSessionResult> {
        let process_session_id = canonical_session_id(&command.process_session_id)?;
        if command.cmd.is_empty()
            || command.cmd.len() > MAX_COMMAND_BYTES
            || command.cmd.contains('\0')
        {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_process_command",
                format!("cmd must contain 1 to {MAX_COMMAND_BYTES} bytes and no NUL characters"),
            ));
        }
        let yield_time = Duration::from_millis(u64::from(command.yield_time_ms.clamp(250, 30_000)));
        let existing = {
            self.sessions
                .lock()
                .expect("process session lock poisoned")
                .get(&process_session_id)
                .cloned()
        };
        if let Some(existing) = existing {
            existing.wait_for_change(yield_time).await;
            return self
                .snapshot_session(
                    &existing,
                    &process_session_id,
                    command_id,
                    FailureCertainty::Unknown,
                )
                .await;
        }
        if self.take_cancelled_start(&process_session_id) {
            return Ok(terminated_result(process_session_id, command.tty));
        }
        let workdir =
            resolve_tool_path(root, root, command.workdir.as_deref().unwrap_or("."), true)?;
        if !workdir.is_dir() {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_workdir",
                "process session workdir must be a directory",
            ));
        }
        if let Some(journal) = &self.journal {
            journal
                .begin_process_session(&process_session_id, command.tty)
                .await
                .map_err(|error| journal_error(error, FailureCertainty::Known))?;
        }

        // The first shell is only a launch barrier. The user command cannot
        // begin until its PID birth identity is durable. If this daemon dies
        // first, the child observes EOF and exits without running the command.
        let (mut launch_gate, child_gate) =
            UnixStream::pair().map_err(|error| io_error(error, FailureCertainty::Known))?;
        let child_gate_fd = child_gate.as_raw_fd();
        let daemon_pid = std::process::id();
        let command_shell = command_shell();
        let mut process = Command::new("/bin/sh");
        process
            .args(["-c", PROCESS_START_WRAPPER, "athena-process-session"])
            .arg(&command_shell)
            .arg(&command.cmd)
            .current_dir(workdir)
            .env_clear()
            .envs(user_code_process_environment())
            .kill_on_drop(false);

        let (tty_input, tty_output) = if command.tty {
            let pty = nix::pty::openpty(None, None).map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "process_session_start_failed",
                    format!("could not allocate a pseudo-terminal: {error}"),
                )
            })?;
            let master = File::from(pty.master);
            let master_reader = master
                .try_clone()
                .map_err(|error| io_error(error, FailureCertainty::Known))?;
            let slave = File::from(pty.slave);
            let slave_fd = slave.as_raw_fd();
            process
                .stdin(Stdio::from(
                    slave
                        .try_clone()
                        .map_err(|error| io_error(error, FailureCertainty::Known))?,
                ))
                .stdout(Stdio::from(
                    slave
                        .try_clone()
                        .map_err(|error| io_error(error, FailureCertainty::Known))?,
                ))
                .stderr(Stdio::from(slave));
            unsafe {
                process.pre_exec(move || {
                    configure_process_child(child_gate_fd, daemon_pid, Some(slave_fd))
                });
            }
            (
                Some(ProcessInput::Tty(tokio::fs::File::from_std(master))),
                Some(tokio::fs::File::from_std(master_reader)),
            )
        } else {
            process
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            unsafe {
                process.pre_exec(move || configure_process_child(child_gate_fd, daemon_pid, None));
            }
            (None, None)
        };

        let mut child = match process.spawn() {
            Ok(child) => child,
            Err(error) => {
                if let Some(journal) = &self.journal {
                    let _ = journal.forget_process_session(&process_session_id).await;
                }
                return Err(EndpointApplicationError::known_unavailable(
                    "process_session_start_failed",
                    format!("could not start process session: {error}"),
                ));
            }
        };
        drop(child_gate);
        let Some(pid) = child.id() else {
            let _ = child.wait().await;
            if let Some(journal) = &self.journal {
                let _ = journal.forget_process_session(&process_session_id).await;
            }
            return Err(EndpointApplicationError::known_unavailable(
                "process_session_start_failed",
                "process session started without a process identity",
            ));
        };
        let process_start_id = match crate::lifecycle::process_start_id(pid).await {
            Ok(identity) => identity,
            Err(error) => {
                if let Ok(process_group_id) = i32::try_from(pid) {
                    terminate_process_group(process_group_id);
                }
                let _ = child.wait().await;
                if let Some(journal) = &self.journal {
                    let _ = journal.forget_process_session(&process_session_id).await;
                }
                return Err(lifecycle_error(error, FailureCertainty::Known));
            }
        };
        let process_group_id = match crate::lifecycle::process_group_id(pid).await {
            Ok(group) if group == i32::try_from(pid).unwrap_or_default() => group,
            Ok(group) => {
                terminate_process_group(group);
                let _ = child.wait().await;
                if let Some(journal) = &self.journal {
                    let _ = journal.forget_process_session(&process_session_id).await;
                }
                return Err(EndpointApplicationError::known_unavailable(
                    "process_session_start_failed",
                    "process session did not become its own process group",
                ));
            }
            Err(error) => {
                if let Ok(process_group_id) = i32::try_from(pid) {
                    terminate_process_group(process_group_id);
                }
                let _ = child.wait().await;
                if let Some(journal) = &self.journal {
                    let _ = journal.forget_process_session(&process_session_id).await;
                }
                return Err(lifecycle_error(error, FailureCertainty::Known));
            }
        };
        if let Some(journal) = &self.journal {
            if let Err(error) = journal
                .record_process_session_running(
                    &process_session_id,
                    pid,
                    &process_start_id,
                    process_group_id,
                )
                .await
            {
                terminate_process_group(process_group_id);
                let _ = child.wait().await;
                let _ = journal.forget_process_session(&process_session_id).await;
                return Err(journal_error(error, FailureCertainty::Known));
            }
        }
        let input = tty_input.or_else(|| child.stdin.take().map(ProcessInput::Pipe));
        let stdout = child.stdout.take();
        let stderr = child.stderr.take();
        let session = Arc::new(ProcessSession {
            pid,
            process_start_id,
            process_group_id,
            tty: command.tty,
            input: Mutex::new(input),
            status: Mutex::new(ProcessStatus::Running),
            termination_requested: AtomicBool::new(false),
            terminal_projection_command_id: Mutex::new(None),
            output: Mutex::new(CollectedOutput::default()),
            changed: Notify::new(),
        });
        enum Registration {
            Registered,
            Cancelled,
            Duplicate,
        }
        let registration = {
            let now = Instant::now();
            let mut cancelled = self
                .cancelled_starts
                .lock()
                .expect("cancelled process start lock poisoned");
            cancelled
                .retain(|_, recorded| now.duration_since(*recorded) < CANCELLED_START_RETENTION);
            if cancelled.remove(&process_session_id).is_some() {
                Registration::Cancelled
            } else {
                let mut sessions = self.sessions.lock().expect("process session lock poisoned");
                if sessions.contains_key(&process_session_id) {
                    Registration::Duplicate
                } else {
                    sessions.insert(process_session_id.clone(), Arc::clone(&session));
                    Registration::Registered
                }
            }
        };
        match registration {
            Registration::Cancelled => {
                terminate_process_group(process_group_id);
                let _ = child.wait().await;
                if let Some(journal) = &self.journal {
                    let _ = journal.forget_process_session(&process_session_id).await;
                }
                return Ok(terminated_result(process_session_id, command.tty));
            }
            Registration::Duplicate => {
                terminate_process_group(process_group_id);
                let _ = child.wait().await;
                if let Some(journal) = &self.journal {
                    let _ = journal.forget_process_session(&process_session_id).await;
                }
                return Err(EndpointApplicationError::known_conflict(
                    "duplicate_process_session",
                    "process_session_id is already active",
                ));
            }
            Registration::Registered => {}
        }
        if let Err(error) = launch_gate.write_all(b"1\n") {
            self.sessions
                .lock()
                .expect("process session lock poisoned")
                .remove(&process_session_id);
            terminate_process_group(process_group_id);
            let _ = child.wait().await;
            if let Some(journal) = &self.journal {
                let _ = journal.forget_process_session(&process_session_id).await;
            }
            return Err(io_error(error, FailureCertainty::Unknown));
        }
        drop(launch_gate);
        let mut output_readers = Vec::new();
        if let Some(reader) = tty_output {
            output_readers.push(spawn_output_reader(Arc::clone(&session), reader));
        } else {
            if let Some(reader) = stdout {
                output_readers.push(spawn_output_reader(Arc::clone(&session), reader));
            }
            if let Some(reader) = stderr {
                output_readers.push(spawn_output_reader(Arc::clone(&session), reader));
            }
        }
        let wait_session = Arc::clone(&session);
        let wait_process_session_id = process_session_id.clone();
        let wait_journal = self.journal.clone();
        tokio::spawn(async move {
            let status = child.wait().await;
            for reader in output_readers {
                let _ = reader.await;
            }
            let mut current = wait_session.status.lock().await;
            if matches!(*current, ProcessStatus::Running) {
                *current = if wait_session.termination_requested.load(Ordering::Acquire) {
                    ProcessStatus::Terminated
                } else {
                    ProcessStatus::Exited(
                        status.ok().and_then(|status| status.code()).unwrap_or(-1),
                    )
                };
            }
            let terminal_status = *current;
            drop(current);
            if let Some(journal) = wait_journal.as_ref() {
                if let Err(error) = wait_session
                    .persist_terminal(
                        &wait_process_session_id,
                        terminal_status,
                        journal,
                        None,
                        FailureCertainty::Unknown,
                    )
                    .await
                {
                    tracing::warn!(
                        process_session_id = %wait_process_session_id,
                        %error,
                        "failed to persist terminal process-session projection"
                    );
                }
            }
            wait_session.input.lock().await.take();
            wait_session.changed.notify_waiters();
        });
        session.wait_for_terminal(yield_time).await;
        self.snapshot_session(
            &session,
            &process_session_id,
            command_id,
            FailureCertainty::Unknown,
        )
        .await
    }

    pub(super) async fn interact(
        &self,
        process_session_id: &str,
        command_id: &str,
        chars: Option<&[u8]>,
        yield_time_ms: u32,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<ProcessSessionResult> {
        let process_session_id = canonical_session_id(process_session_id)?;
        let Some(session) = self
            .sessions
            .lock()
            .expect("process session lock poisoned")
            .get(&process_session_id)
            .cloned()
        else {
            return Ok(lost_result(process_session_id));
        };
        if cancellation.is_cancelled() {
            return Err(interaction_cancelled_error(FailureCertainty::Known));
        }
        if let Some(chars) = chars {
            let mut input = session.input.lock().await;
            let writer = input.as_mut().ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "process_session_not_running",
                    "process session no longer accepts input",
                )
            })?;
            let write = async {
                match writer {
                    ProcessInput::Pipe(writer) => writer.write_all(chars).await,
                    ProcessInput::Tty(writer) => writer.write_all(chars).await,
                }?;
                match writer {
                    ProcessInput::Pipe(writer) => writer.flush().await,
                    ProcessInput::Tty(writer) => writer.flush().await,
                }
            };
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Err(interaction_cancelled_error(FailureCertainty::Unknown)),
                result = write => result.map_err(|error| io_error(error, FailureCertainty::Unknown))?,
            }
        }
        let certainty = if chars.is_some() {
            FailureCertainty::Unknown
        } else {
            FailureCertainty::Known
        };
        if session
            .wait_for_change_or_cancel(
                Duration::from_millis(u64::from(yield_time_ms.clamp(250, 30_000))),
                cancellation,
            )
            .await
        {
            return Err(interaction_cancelled_error(certainty));
        }
        self.snapshot_session(&session, &process_session_id, command_id, certainty)
            .await
    }

    pub(super) async fn terminate(
        &self,
        process_session_id: &str,
        command_id: &str,
    ) -> ApplicationResult<ProcessSessionResult> {
        let process_session_id = canonical_session_id(process_session_id)?;
        let session = {
            let now = Instant::now();
            let mut cancelled = self
                .cancelled_starts
                .lock()
                .expect("cancelled process start lock poisoned");
            cancelled
                .retain(|_, recorded| now.duration_since(*recorded) < CANCELLED_START_RETENTION);
            let session = self
                .sessions
                .lock()
                .expect("process session lock poisoned")
                .get(&process_session_id)
                .cloned();
            if session.is_none() {
                cancelled.insert(process_session_id.clone(), now);
            }
            session
        };
        let Some(session) = session else {
            return Ok(lost_result(process_session_id));
        };
        let running = matches!(*session.status.lock().await, ProcessStatus::Running);
        if running {
            session.termination_requested.store(true, Ordering::Release);
            crate::lifecycle::validate_process_identity_or_absent(
                session.pid,
                &session.process_start_id,
                session.process_group_id,
            )
            .await
            .map_err(|error| lifecycle_error(error, FailureCertainty::Known))?;
            terminate_process_group(session.process_group_id);
        }
        session.input.lock().await.take();
        session.changed.notify_waiters();
        session.wait_for_terminal(Duration::from_secs(5)).await;
        self.snapshot_session(
            &session,
            &process_session_id,
            command_id,
            if running {
                FailureCertainty::Unknown
            } else {
                FailureCertainty::Known
            },
        )
        .await
    }
}

impl ProcessSession {
    async fn wait_for_change(&self, duration: Duration) {
        let notified = self.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.output.lock().await.has_output()
            || !matches!(*self.status.lock().await, ProcessStatus::Running)
        {
            return;
        }
        let _ = tokio::time::timeout(duration, notified).await;
    }

    async fn wait_for_terminal(&self, duration: Duration) {
        let deadline = tokio::time::Instant::now() + duration;
        loop {
            let notified = self.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if !matches!(*self.status.lock().await, ProcessStatus::Running) {
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return;
            }
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }

    async fn wait_for_change_or_cancel(
        &self,
        duration: Duration,
        cancellation: &CancellationToken,
    ) -> bool {
        let notified = self.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.output.lock().await.has_output()
            || !matches!(*self.status.lock().await, ProcessStatus::Running)
        {
            return false;
        }
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => true,
            _ = tokio::time::timeout(duration, notified) => false,
        }
    }

    async fn persist_terminal(
        &self,
        process_session_id: &str,
        status: ProcessStatus,
        journal: &EndpointJournal,
        terminal_command_id: Option<&str>,
        certainty: FailureCertainty,
    ) -> ApplicationResult<()> {
        let (state, exit_code) = match status {
            ProcessStatus::Running => return Ok(()),
            ProcessStatus::Exited(code) => ("exited", Some(code)),
            ProcessStatus::Terminated => ("terminated", None),
        };
        let (output, original_output_bytes, omitted_output_bytes, truncated) =
            self.output.lock().await.projection();
        journal
            .record_process_session_terminal(
                process_session_id,
                state,
                output,
                original_output_bytes,
                omitted_output_bytes,
                truncated,
                exit_code,
                terminal_command_id.map(str::to_string),
            )
            .await
            .map_err(|error| journal_error(error, certainty))
    }

    async fn snapshot(
        &self,
        process_session_id: &str,
        command_id: &str,
        journal: Option<&EndpointJournal>,
        certainty: FailureCertainty,
    ) -> ApplicationResult<SessionSnapshot> {
        let status = *self.status.lock().await;
        let terminal_command_id = if matches!(status, ProcessStatus::Running) {
            None
        } else {
            let mut owner = self.terminal_projection_command_id.lock().await;
            Some(owner.get_or_insert_with(|| command_id.to_string()).clone())
        };
        if let (Some(journal), Some(terminal_command_id)) =
            (journal, terminal_command_id.as_deref())
        {
            self.persist_terminal(
                process_session_id,
                status,
                journal,
                Some(terminal_command_id),
                certainty,
            )
            .await?;
        }
        let (output, original_output_bytes, omitted_output_bytes, truncated) =
            self.output.lock().await.drain_projection();
        let (phase, exit_code) = match status {
            ProcessStatus::Running => (ProcessSessionPhase::Running, None),
            ProcessStatus::Exited(code) => (ProcessSessionPhase::Exited, Some(code)),
            ProcessStatus::Terminated => (ProcessSessionPhase::Terminated, None),
        };
        Ok(SessionSnapshot {
            result: ProcessSessionResult {
                process_session_id: process_session_id.to_string(),
                phase: phase.into(),
                output,
                original_output_bytes,
                omitted_output_bytes,
                truncated,
                exit_code,
                tty: self.tty,
            },
            terminal_command_id,
        })
    }
}

fn spawn_output_reader<R>(session: Arc<ProcessSession>, mut reader: R) -> JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut bytes = vec![0_u8; 16 * 1024];
        loop {
            match reader.read(&mut bytes).await {
                Ok(0) | Err(_) => break,
                Ok(count) => {
                    session.output.lock().await.append(&bytes[..count]);
                    session.changed.notify_waiters();
                }
            }
        }
    })
}

fn command_shell() -> PathBuf {
    resolve_command_shell(
        env::var_os("SHELL").as_deref(),
        env::var_os("PATH").as_deref(),
    )
}

fn resolve_command_shell(preferred: Option<&OsStr>, search_path: Option<&OsStr>) -> PathBuf {
    if let Some(shell) = preferred
        .and_then(|candidate| resolve_executable(candidate, search_path))
        .filter(|path| compatible_command_shell(path))
    {
        return shell;
    }

    #[cfg(target_os = "macos")]
    const FALLBACK_SHELLS: &[&str] = &["/bin/zsh", "/bin/bash", "/bin/sh"];
    #[cfg(not(target_os = "macos"))]
    const FALLBACK_SHELLS: &[&str] = &["/bin/bash", "/usr/bin/bash", "/bin/sh"];

    FALLBACK_SHELLS
        .iter()
        .map(PathBuf::from)
        .find(|path| executable_file(path))
        .unwrap_or_else(|| PathBuf::from("/bin/sh"))
}

fn resolve_executable(candidate: &OsStr, search_path: Option<&OsStr>) -> Option<PathBuf> {
    let candidate = PathBuf::from(candidate);
    if candidate.components().count() > 1 {
        return executable_file(&candidate).then_some(candidate);
    }
    search_path.and_then(|search_path| {
        env::split_paths(search_path)
            .map(|directory| directory.join(&candidate))
            .find(|path| executable_file(path))
    })
}

fn executable_file(path: &Path) -> bool {
    std::fs::metadata(path)
        .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
}

fn compatible_command_shell(path: &Path) -> bool {
    !matches!(
        path.file_name().and_then(OsStr::to_str),
        Some("fish" | "nu")
    )
}

fn canonical_session_id(value: &str) -> ApplicationResult<String> {
    let id = Uuid::parse_str(value).map_err(|_| {
        EndpointApplicationError::known_failed_precondition(
            "invalid_process_session",
            "process_session_id must be a canonical UUID",
        )
    })?;
    if id.to_string() != value {
        return Err(EndpointApplicationError::known_failed_precondition(
            "invalid_process_session",
            "process_session_id must be a canonical UUID",
        ));
    }
    Ok(value.to_string())
}

fn lost_result(process_session_id: String) -> ProcessSessionResult {
    ProcessSessionResult {
        process_session_id,
        phase: ProcessSessionPhase::Lost.into(),
        output: Vec::new(),
        original_output_bytes: 0,
        omitted_output_bytes: 0,
        truncated: false,
        exit_code: None,
        tty: false,
    }
}

fn terminated_result(process_session_id: String, tty: bool) -> ProcessSessionResult {
    ProcessSessionResult {
        process_session_id,
        phase: ProcessSessionPhase::Terminated.into(),
        output: Vec::new(),
        original_output_bytes: 0,
        omitted_output_bytes: 0,
        truncated: false,
        exit_code: None,
        tty,
    }
}

fn terminate_process_group(process_group_id: i32) {
    unsafe {
        libc::kill(-process_group_id, libc::SIGTERM);
        libc::kill(-process_group_id, libc::SIGKILL);
    }
}

fn io_error(error: io::Error, certainty: FailureCertainty) -> super::EndpointApplicationError {
    let message = format!("process session I/O failed: {error}");
    match certainty {
        FailureCertainty::Known => EndpointApplicationError::known(
            FailureKind::Unavailable,
            "process_session_io_failed",
            message,
            true,
        ),
        FailureCertainty::Unknown => EndpointApplicationError::outcome_unknown(
            FailureKind::Unavailable,
            "process_session_io_failed",
            message,
            true,
        ),
    }
}

fn interaction_cancelled_error(certainty: FailureCertainty) -> super::EndpointApplicationError {
    let kind = FailureKind::FailedPrecondition;
    let code = "process_session_interaction_cancelled";
    let message = "process session interaction was cancelled";
    match certainty {
        FailureCertainty::Known => EndpointApplicationError::known(kind, code, message, false),
        FailureCertainty::Unknown => {
            EndpointApplicationError::outcome_unknown(kind, code, message, false)
        }
    }
}

fn journal_error(
    error: crate::journal::JournalError,
    certainty: FailureCertainty,
) -> super::EndpointApplicationError {
    let message = format!("process session ownership journal failed: {error}");
    match certainty {
        FailureCertainty::Known => EndpointApplicationError::known(
            FailureKind::Unavailable,
            "process_session_journal_failed",
            message,
            true,
        ),
        FailureCertainty::Unknown => EndpointApplicationError::outcome_unknown(
            FailureKind::Unavailable,
            "process_session_journal_failed",
            message,
            true,
        ),
    }
}

fn lifecycle_error(
    error: crate::lifecycle::LifecycleError,
    certainty: FailureCertainty,
) -> super::EndpointApplicationError {
    let message = format!("process session identity failed: {error}");
    match certainty {
        FailureCertainty::Known => EndpointApplicationError::known(
            FailureKind::Unavailable,
            "process_session_identity_failed",
            message,
            true,
        ),
        FailureCertainty::Unknown => EndpointApplicationError::outcome_unknown(
            FailureKind::Unavailable,
            "process_session_identity_failed",
            message,
            true,
        ),
    }
}

#[cfg(test)]
#[path = "process_session_tests.rs"]
mod tests;
