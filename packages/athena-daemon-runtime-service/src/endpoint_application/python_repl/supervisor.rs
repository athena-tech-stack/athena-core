//! Bounded per-(owner_key, attachment_id) CPython REPL kernel supervisor.
//!
//! Spawns the daemon-embedded pure-stdlib `repl_shim.py`, serializes cells per
//! kernel, refreshes short-lived Agent JWTs over stdin without restarting,
//! handles soft SIGINT timeouts + 3s SIGKILL escalation, caps output sizes,
//! reaps idle kernels, and evicts oldest idle kernels beyond `max_kernels`.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::{Duration, Instant},
};

use athena_proto::runtime::endpoint::v1::{PythonCellDisplayOutput, PythonCellResult};
use athena_proto::transport::ENDPOINT_GATEWAY_MAX_PAYLOAD_BYTES;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{Child, ChildStdin, ChildStdout, Command},
    sync::{Mutex, OwnedSemaphorePermit, Semaphore},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use uuid::Uuid;

use crate::endpoint_runtime::EndpointApplicationError;

use super::venv::resolve_repl_interpreter;

pub const REPL_SHIM_SOURCE: &str = include_str!("repl_shim.py");

pub const DEFAULT_CELL_TIMEOUT_S: u32 = 60;
pub const MAX_CELL_TIMEOUT_S: u32 = 300;
const SOFT_INTERRUPT_GRACE: Duration = Duration::from_secs(3);
use athena_proto::transport::REPL_HANDSHAKE_TIMEOUT;
const DEFAULT_IDLE_TTL: Duration = Duration::from_secs(30 * 60);
const DEFAULT_MAX_KERNELS: usize = 16;
const MAX_STREAM_OUTPUT_BYTES: usize = 48 * 1024;
const MAX_RESULT_TEXT_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PythonReplKey {
    pub owner_key: String,
    pub attachment_id: String,
}

#[derive(Debug, Clone)]
pub struct PythonCellRequest {
    pub owner_key: String,
    pub attachment_id: String,
    pub binding_id: String,
    pub worktree_path: PathBuf,
    pub code: String,
    pub timeout_s: u32,
    pub reset: bool,
    pub base_url: Option<String>,
    pub lab_id: Option<String>,
    pub token: Option<String>,
}

struct LiveKernel {
    _permit: OwnedSemaphorePermit,
    idle_timer: Option<AbortOnDropHandle<()>>,
    child: Child,
    pid: Option<u32>,
    stdin: ChildStdin,
    stdout_lines: tokio::io::Lines<BufReader<ChildStdout>>,
    binding_id: String,
    worktree_path: PathBuf,
    bootstrapped: bool,
    last_used: Instant,
}

impl LiveKernel {
    async fn send_json(&mut self, value: &serde_json::Value) -> Result<(), String> {
        let mut line = serde_json::to_string(value).map_err(|e| e.to_string())?;
        line.push('\n');
        self.stdin
            .write_all(line.as_bytes())
            .await
            .map_err(|e| format!("failed to write to REPL stdin: {e}"))?;
        self.stdin
            .flush()
            .await
            .map_err(|e| format!("failed to flush REPL stdin: {e}"))
    }

    async fn read_event(&mut self) -> Result<Option<serde_json::Value>, String> {
        match self.stdout_lines.next_line().await {
            Ok(Some(line)) => serde_json::from_str(&line)
                .map(Some)
                .map_err(|e| format!("invalid REPL protocol frame: {e}")),
            Ok(None) => Ok(None),
            Err(e) => Err(format!("failed reading REPL stdout: {e}")),
        }
    }

    async fn kill_hard(&mut self) {
        if let Some(pid) = self.pid.take() {
            kill_process_group(pid);
        }
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

impl Drop for LiveKernel {
    fn drop(&mut self) {
        if let Some(pid) = self.pid.take() {
            kill_process_group(pid);
        }
    }
}

#[cfg(unix)]
pub(super) fn kill_process_group(pid: u32) {
    if let Ok(pgid) = i32::try_from(pid) {
        if pgid > 0 {
            // SAFETY: negative pid targets the process group led by the kernel child.
            unsafe {
                libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }
}

#[cfg(not(unix))]
pub(super) fn kill_process_group(_pid: u32) {}

struct KernelSlot {
    kernel: Option<LiveKernel>,
    pending_reset_reason: Option<String>,
}

impl KernelSlot {
    fn new() -> Self {
        Self {
            kernel: None,
            pending_reset_reason: None,
        }
    }
}

#[derive(Clone)]
pub struct PythonReplSupervisor {
    slots: Arc<Mutex<HashMap<PythonReplKey, Arc<Mutex<KernelSlot>>>>>,
    capacity: Arc<Semaphore>,
    idle_ttl: Duration,
    interpreter_override: Option<PathBuf>,
}

impl Default for PythonReplSupervisor {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_KERNELS, DEFAULT_IDLE_TTL)
    }
}

impl PythonReplSupervisor {
    pub fn new(max_kernels: usize, idle_ttl: Duration) -> Self {
        Self {
            slots: Arc::new(Mutex::new(HashMap::new())),
            capacity: Arc::new(Semaphore::new(max_kernels.max(1))),
            idle_ttl,
            interpreter_override: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_interpreter_override(mut self, interpreter: PathBuf) -> Self {
        self.interpreter_override = Some(interpreter);
        self
    }

    pub async fn execute(
        &self,
        request: PythonCellRequest,
        cancellation: &CancellationToken,
    ) -> Result<PythonCellResult, EndpointApplicationError> {
        let timeout_s = if request.timeout_s == 0 {
            DEFAULT_CELL_TIMEOUT_S
        } else {
            request.timeout_s.min(MAX_CELL_TIMEOUT_S)
        };
        let key = PythonReplKey {
            owner_key: request.owner_key.clone(),
            attachment_id: request.attachment_id.clone(),
        };

        let slot = self.get_or_create_slot(&key).await;
        let result = self
            .execute_in_slot(slot, request, timeout_s, cancellation)
            .await;
        // No waiter can acquire a slot between this check and removal.
        let mut map = self.slots.lock().await;
        let mut history = DEFAULT_MAX_KERNELS;
        map.retain(|_, slot| {
            if Arc::strong_count(slot) > 1 {
                return true;
            }
            let Ok(guard) = slot.try_lock() else {
                return true;
            };
            if guard.kernel.is_some() {
                return true;
            }
            if guard.pending_reset_reason.is_some() && history > 0 {
                history -= 1;
                return true;
            }
            false
        });
        result
    }

    async fn execute_in_slot(
        &self,
        slot: Arc<Mutex<KernelSlot>>,
        request: PythonCellRequest,
        timeout_s: u32,
        cancellation: &CancellationToken,
    ) -> Result<PythonCellResult, EndpointApplicationError> {
        let mut guard = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(EndpointApplicationError::known_failed_precondition(
                "cancelled", "Python cell cancelled before dispatch",
            )),
            guard = slot.lock() => guard,
        };

        if request.reset {
            guard.retire("explicit_reset").await;
        } else if let Some(existing) = guard.kernel.as_mut() {
            let needs_auth_bootstrap = !existing.bootstrapped
                && request.base_url.is_some()
                && request.lab_id.is_some()
                && request.token.is_some();
            if existing.binding_id != request.binding_id
                || existing.worktree_path != request.worktree_path
            {
                guard.retire("binding_changed").await;
            } else if needs_auth_bootstrap {
                guard.retire("auth_context_changed").await;
            } else if matches!(existing.child.try_wait(), Ok(Some(_))) {
                guard.retire("process_exited").await;
            }
        }

        if guard.kernel.is_none() {
            let permit = self.reserve_kernel().await?;
            let interpreter = match &self.interpreter_override {
                Some(path) => path.clone(),
                None => {
                    resolve_repl_interpreter(&request.worktree_path, None, cancellation).await?
                }
            };
            let mut spawned = spawn_kernel(
                permit,
                &interpreter,
                &request.worktree_path,
                &request.binding_id,
            )?;
            let startup = tokio::select! {
                biased;
                _ = cancellation.cancelled() => Err(EndpointApplicationError::known_failed_precondition(
                    "cancelled", "Python kernel startup cancelled",
                )),
                result = initialize_kernel(&mut spawned, &request) => result,
            };
            if let Err(err) = startup {
                spawned.kill_hard().await;
                return Err(err);
            }
            guard.kernel = Some(spawned);
        } else if let Some(token) = request.token.as_deref() {
            let token_err = match guard.kernel.as_mut() {
                Some(kernel) if kernel.bootstrapped => {
                    tokio::select! {
                        _ = cancellation.cancelled() => Some((
                            "cancelled",
                            EndpointApplicationError::known_failed_precondition(
                                "cancelled",
                                "Python token refresh cancelled",
                            ),
                        )),
                        result = update_kernel_token(kernel, token) => result
                            .err()
                            .map(|err| ("token_refresh_failed", err)),
                    }
                }
                _ => None,
            };
            if let Some((reason, err)) = token_err {
                if let Some(mut stale) = guard.kernel.take() {
                    stale.kill_hard().await;
                }
                guard.pending_reset_reason = Some(reason.to_owned());
                return Err(err);
            }
        }

        let reset_reason = guard.pending_reset_reason.take();
        let cell_id = Uuid::new_v4().to_string();
        let exec_outcome = {
            let kernel = guard.kernel.as_mut().expect("kernel initialized above");
            run_cell(
                kernel,
                &cell_id,
                &request.code,
                Duration::from_secs(u64::from(timeout_s)),
                cancellation,
            )
            .await
        };

        match exec_outcome {
            CellRunOutcome::Completed(mut output) => {
                let now = Instant::now();
                let kernel = guard.kernel.as_mut().expect("completed kernel");
                kernel.last_used = now;
                let weak = Arc::downgrade(&slot);
                let ttl = self.idle_ttl;
                // Each idle kernel owns one deadline. Reuse replaces it and shutdown drops it.
                kernel.idle_timer = Some(AbortOnDropHandle::new(tokio::spawn(async move {
                    tokio::time::sleep(ttl).await;
                    let Some(slot) = weak.upgrade() else { return };
                    let mut guard = slot.lock().await;
                    if guard
                        .kernel
                        .as_ref()
                        .is_some_and(|kernel| kernel.last_used == now)
                    {
                        guard.retire("idle_reaped").await;
                    }
                })));
                output.reset_reason = reset_reason;
                Ok(output)
            }
            CellRunOutcome::HardKilled { mut output, reason } => {
                guard.retire(reason).await;
                output.reset_reason = reset_reason;
                Ok(output)
            }
            CellRunOutcome::TransportFailed(message) => {
                guard.retire("process_exited").await;
                Err(EndpointApplicationError::outcome_unknown(
                    athena_core_control::FailureKind::Unavailable,
                    "repl_kernel_failed",
                    message,
                    false,
                ))
            }
        }
    }

    pub async fn shutdown_all(&self) {
        let entries: Vec<Arc<Mutex<KernelSlot>>> = {
            let mut map = self.slots.lock().await;
            map.drain().map(|(_, slot)| slot).collect()
        };
        for slot in entries {
            let mut guard = slot.lock().await;
            if let Some(mut kernel) = guard.kernel.take() {
                kernel.kill_hard().await;
            }
        }
    }

    async fn get_or_create_slot(&self, key: &PythonReplKey) -> Arc<Mutex<KernelSlot>> {
        let mut map = self.slots.lock().await;
        Arc::clone(
            map.entry(key.clone())
                .or_insert_with(|| Arc::new(Mutex::new(KernelSlot::new()))),
        )
    }

    async fn reserve_kernel(&self) -> Result<OwnedSemaphorePermit, EndpointApplicationError> {
        if let Ok(permit) = self.capacity.clone().try_acquire_owned() {
            return Ok(permit);
        }
        // Hold the candidate lock through retirement. Busy and starting kernels
        // keep their permits even when their slot cannot be inspected.
        let candidate = self
            .slots
            .lock()
            .await
            .values()
            .filter_map(|slot| slot.clone().try_lock_owned().ok())
            .filter(|slot| slot.kernel.is_some())
            .min_by_key(|slot| slot.kernel.as_ref().unwrap().last_used);
        if let Some(mut idle) = candidate {
            idle.retire("evicted_idle").await;
        }
        self.capacity.clone().try_acquire_owned().map_err(|_| {
            EndpointApplicationError::known_resource_exhausted(
                "repl_capacity",
                "All Python kernels are busy",
            )
        })
    }
}

impl KernelSlot {
    async fn retire(&mut self, reason: &str) {
        if let Some(mut old) = self.kernel.take() {
            old.kill_hard().await;
        }
        self.pending_reset_reason = Some(reason.to_owned());
    }
}

enum CellRunOutcome {
    Completed(PythonCellResult),
    HardKilled {
        output: PythonCellResult,
        reason: &'static str,
    },
    TransportFailed(String),
}

fn spawn_kernel(
    permit: OwnedSemaphorePermit,
    interpreter: &Path,
    worktree_path: &Path,
    binding_id: &str,
) -> Result<LiveKernel, EndpointApplicationError> {
    let mut cmd = Command::new(interpreter);
    cmd.arg("-u")
        .arg("-c")
        .arg(REPL_SHIM_SOURCE)
        .current_dir(worktree_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);

    #[cfg(unix)]
    {
        // SAFETY: `setpgid(0, 0)` runs in the freshly forked child before exec
        // so killing `-pid` cleanly reaps the kernel and all its subprocesses.
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }

    let mut child = cmd.spawn().map_err(|error| {
        EndpointApplicationError::known_failed_precondition(
            "repl_spawn_failed",
            format!(
                "failed to spawn Python REPL '{}': {error}",
                interpreter.display()
            ),
        )
    })?;
    let pid = child.id();
    let stdin = child.stdin.take().ok_or_else(|| {
        EndpointApplicationError::known_internal("repl_stdin_missing", "REPL stdin pipe missing")
    })?;
    let stdout = child.stdout.take().ok_or_else(|| {
        EndpointApplicationError::known_internal("repl_stdout_missing", "REPL stdout pipe missing")
    })?;

    let kernel = LiveKernel {
        _permit: permit,
        idle_timer: None,
        child,
        pid,
        stdin,
        stdout_lines: BufReader::new(stdout).lines(),
        binding_id: binding_id.to_owned(),
        worktree_path: worktree_path.to_path_buf(),
        bootstrapped: false,
        last_used: Instant::now(),
    };

    Ok(kernel)
}

async fn initialize_kernel(
    kernel: &mut LiveKernel,
    request: &PythonCellRequest,
) -> Result<(), EndpointApplicationError> {
    let ready = tokio::time::timeout(REPL_HANDSHAKE_TIMEOUT, kernel.read_event())
        .await
        .map_err(|_| {
            EndpointApplicationError::known_internal(
                "repl_ready_timeout",
                "Python REPL ready handshake timed out",
            )
        })?
        .map_err(|e| EndpointApplicationError::known_internal("repl_ready_failed", e))?;
    if ready
        .as_ref()
        .and_then(|ev| ev.get("event"))
        .and_then(|v| v.as_str())
        != Some("ready")
    {
        return Err(EndpointApplicationError::known_internal(
            "repl_ready_invalid",
            format!("unexpected REPL startup frame: {ready:?}"),
        ));
    }
    if let (Some(base_url), Some(lab_id), Some(token)) = (
        request.base_url.as_deref(),
        request.lab_id.as_deref(),
        request.token.as_deref(),
    ) {
        tokio::time::timeout(
            REPL_HANDSHAKE_TIMEOUT,
            bootstrap_kernel(kernel, base_url, lab_id, token),
        )
        .await
        .map_err(|_| {
            EndpointApplicationError::known_internal(
                "repl_bootstrap_timeout",
                "Python REPL SDK bootstrap timed out",
            )
        })??;
    }
    Ok(())
}

async fn bootstrap_kernel(
    kernel: &mut LiveKernel,
    base_url: &str,
    lab_id: &str,
    token: &str,
) -> Result<(), EndpointApplicationError> {
    let req_id = format!("bootstrap-{}", Uuid::new_v4());
    kernel
        .send_json(&serde_json::json!({
            "type": "bootstrap",
            "id": req_id,
            "base_url": base_url,
            "lab_id": lab_id,
            "token": token,
        }))
        .await
        .map_err(|e| EndpointApplicationError::known_internal("repl_bootstrap_send_failed", e))?;

    let mut error_msg: Option<String> = None;
    loop {
        let ev = kernel
            .read_event()
            .await
            .map_err(|e| EndpointApplicationError::known_internal("repl_bootstrap_read_failed", e))?
            .ok_or_else(|| {
                EndpointApplicationError::known_internal(
                    "repl_bootstrap_eof",
                    "Python REPL exited during SDK bootstrap",
                )
            })?;
        match ev.get("event").and_then(|v| v.as_str()) {
            Some("error") if ev.get("id").and_then(|v| v.as_str()) == Some(req_id.as_str()) => {
                let ename = ev.get("ename").and_then(|v| v.as_str()).unwrap_or("Error");
                let evalue = ev.get("evalue").and_then(|v| v.as_str()).unwrap_or("");
                error_msg = Some(format!("{ename}: {evalue}"));
            }
            Some("done") if ev.get("id").and_then(|v| v.as_str()) == Some(req_id.as_str()) => {
                if ev.get("status").and_then(|v| v.as_str()) == Some("ok") {
                    kernel.bootstrapped = true;
                    return Ok(());
                }
                return Err(EndpointApplicationError::known_failed_precondition(
                    "repl_bootstrap_failed",
                    error_msg.unwrap_or_else(|| "AthenaClient bootstrap failed".to_owned()),
                ));
            }
            _ => {}
        }
    }
}

async fn update_kernel_token(
    kernel: &mut LiveKernel,
    token: &str,
) -> Result<(), EndpointApplicationError> {
    let req_id = format!("token-{}", Uuid::new_v4());
    kernel
        .send_json(&serde_json::json!({
            "type": "update_token",
            "id": req_id,
            "token": token,
        }))
        .await
        .map_err(|e| EndpointApplicationError::known_internal("repl_token_send_failed", e))?;
    let ev = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match kernel.read_event().await? {
                Some(ev)
                    if ev.get("event").and_then(|v| v.as_str()) == Some("done")
                        && ev.get("id").and_then(|v| v.as_str()) == Some(req_id.as_str()) =>
                {
                    return Ok(ev);
                }
                Some(_) => continue,
                None => return Err("REPL exited during token refresh".to_owned()),
            }
        }
    })
    .await
    .map_err(|_| {
        EndpointApplicationError::known_internal(
            "repl_token_timeout",
            "REPL token refresh timed out",
        )
    })?
    .map_err(|e| EndpointApplicationError::known_internal("repl_token_failed", e))?;
    if ev.get("status").and_then(|v| v.as_str()) != Some("ok") {
        let message = ev
            .get("error")
            .and_then(|v| v.as_str())
            .unwrap_or("REPL token refresh rejected");
        return Err(EndpointApplicationError::known_internal(
            "repl_token_failed",
            message,
        ));
    }
    Ok(())
}

struct BoundedBuffer {
    buf: String,
    cap: usize,
    omitted: usize,
}

impl BoundedBuffer {
    fn new(cap: usize) -> Self {
        Self {
            buf: String::new(),
            cap,
            omitted: 0,
        }
    }

    fn push(&mut self, text: &str) {
        if self.buf.len() >= self.cap {
            self.omitted += text.len();
            return;
        }
        let remaining = self.cap - self.buf.len();
        if text.len() <= remaining {
            self.buf.push_str(text);
        } else {
            let mut split = remaining;
            while split > 0 && !text.is_char_boundary(split) {
                split -= 1;
            }
            self.buf.push_str(&text[..split]);
            self.omitted += text.len() - split;
        }
    }

    fn finish(mut self) -> String {
        if self.omitted > 0 {
            self.buf
                .push_str(&format!("\n[... truncated {} bytes ...]", self.omitted));
        }
        self.buf
    }
}

fn cap_text(text: String, cap: usize) -> String {
    if text.len() <= cap {
        return text;
    }
    let mut split = cap;
    while split > 0 && !text.is_char_boundary(split) {
        split -= 1;
    }
    let omitted = text.len() - split;
    format!("{}\n[... truncated {omitted} bytes ...]", &text[..split])
}

async fn run_cell(
    kernel: &mut LiveKernel,
    cell_id: &str,
    code: &str,
    timeout: Duration,
    cancellation: &CancellationToken,
) -> CellRunOutcome {
    let mut output = PythonCellResult::default();
    let execute = serde_json::json!({"type": "execute", "id": cell_id, "code": code});
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => return cancelled_cell(output),
        sent = kernel.send_json(&execute) => {
            if let Err(err) = sent {
                return CellRunOutcome::TransportFailed(err);
            }
        }
    }

    let mut stdout = BoundedBuffer::new(MAX_STREAM_OUTPUT_BYTES);
    let mut stderr = BoundedBuffer::new(MAX_STREAM_OUTPUT_BYTES);
    let mut display_bytes = 0;
    let mut deadline = tokio::time::Instant::now() + timeout;
    let mut interrupting = false;
    loop {
        let frame = tokio::select! {
            biased;
            _ = cancellation.cancelled() => {
                output.stdout = stdout.finish();
                output.stderr = stderr.finish();
                return cancelled_cell(output);
            }
            _ = tokio::time::sleep_until(deadline) => {
                if interrupting {
                    output.stdout = stdout.finish();
                    output.stderr = stderr.finish();
                    output.error = Some(format!(
                        "TimeoutError: cell exceeded {}s and ignored SIGINT; kernel restarted",
                        timeout.as_secs()
                    ));
                    return CellRunOutcome::HardKilled {
                        output, reason: "killed_after_timeout",
                    };
                }
                interrupting = true;
                deadline = tokio::time::Instant::now() + SOFT_INTERRUPT_GRACE;
                let interrupt = serde_json::json!({"type": "interrupt", "id": cell_id});
                if let Err(err) = kernel.send_json(&interrupt).await {
                    return CellRunOutcome::TransportFailed(err);
                }
                continue;
            }
            frame = kernel.read_event() => frame,
        };
        let ev = match frame {
            Ok(Some(ev)) => ev,
            Ok(None) => {
                return CellRunOutcome::TransportFailed(
                    "Python REPL exited unexpectedly during cell execution".to_owned(),
                )
            }
            Err(err) => return CellRunOutcome::TransportFailed(err),
        };
        if process_cell_event(
            &ev,
            cell_id,
            &mut stdout,
            &mut stderr,
            &mut output,
            &mut display_bytes,
        ) {
            output.stdout = stdout.finish();
            output.stderr = stderr.finish();
            if interrupting {
                output.error.get_or_insert_with(|| {
                    format!(
                        "TimeoutError: cell interrupted after {}s",
                        timeout.as_secs()
                    )
                });
            }
            output.waited_receipt_ids = ev
                .get("waited_receipt_ids")
                .and_then(serde_json::Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(serde_json::Value::as_str)
                .filter_map(|id| Uuid::parse_str(id).ok())
                .map(|id| id.to_string())
                .collect();
            return CellRunOutcome::Completed(output);
        }
    }
}

fn cancelled_cell(mut output: PythonCellResult) -> CellRunOutcome {
    output.error = Some("CancelledError: cell execution cancelled".to_owned());
    CellRunOutcome::HardKilled {
        output,
        reason: "cancelled",
    }
}

fn process_cell_event(
    ev: &serde_json::Value,
    cell_id: &str,
    stdout: &mut BoundedBuffer,
    stderr: &mut BoundedBuffer,
    output: &mut PythonCellResult,
    display_bytes: &mut usize,
) -> bool {
    let ev_id = ev.get("id").and_then(|v| v.as_str());
    match ev.get("event").and_then(|v| v.as_str()) {
        Some("stdout") if ev_id.is_none() || ev_id == Some(cell_id) => {
            if let Some(text) = ev.get("text").and_then(|v| v.as_str()) {
                stdout.push(text);
            }
            false
        }
        Some("stderr") if ev_id.is_none() || ev_id == Some(cell_id) => {
            if let Some(text) = ev.get("text").and_then(|v| v.as_str()) {
                stderr.push(text);
            }
            false
        }
        Some("result") if ev_id == Some(cell_id) => {
            if let Some(text) = ev.get("text").and_then(|v| v.as_str()) {
                output.result = Some(cap_text(text.to_owned(), MAX_RESULT_TEXT_BYTES));
            }
            false
        }
        Some("display") if ev_id.is_none() || ev_id == Some(cell_id) => {
            if !output.display_outputs_truncated {
                if let Some(data) = ev.get("data") {
                    let frame = PythonCellDisplayOutput {
                        data_json: data.to_string(),
                    };
                    let bytes = prost::encoding::message::encoded_len(6, &frame);
                    if bytes > ENDPOINT_GATEWAY_MAX_PAYLOAD_BYTES - *display_bytes {
                        output.display_outputs_truncated = true;
                    } else {
                        *display_bytes += bytes;
                        output.display_outputs.push(frame);
                    }
                }
            }
            false
        }
        Some("error") if ev_id == Some(cell_id) => {
            let tb = ev
                .get("traceback")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str())
                        .collect::<Vec<_>>()
                        .join("")
                })
                .unwrap_or_default();
            let text = if !tb.is_empty() {
                tb
            } else {
                let ename = ev.get("ename").and_then(|v| v.as_str()).unwrap_or("Error");
                let evalue = ev.get("evalue").and_then(|v| v.as_str()).unwrap_or("");
                format!("{ename}: {evalue}")
            };
            output.error = Some(cap_text(text, MAX_RESULT_TEXT_BYTES));
            false
        }
        Some("done") if ev_id == Some(cell_id) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_python() -> PathBuf {
        // Prefer the repo's locked .venv python if available, else python3.
        let repo_venv = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.venv/bin/python");
        if repo_venv.is_file() {
            return repo_venv;
        }
        PathBuf::from("python3")
    }

    fn req(
        dir: &Path,
        owner: &str,
        attachment: &str,
        binding: &str,
        code: &str,
    ) -> PythonCellRequest {
        PythonCellRequest {
            owner_key: owner.to_owned(),
            attachment_id: attachment.to_owned(),
            binding_id: binding.to_owned(),
            worktree_path: dir.to_path_buf(),
            code: code.to_owned(),
            timeout_s: 10,
            reset: false,
            base_url: None,
            lab_id: None,
            token: None,
        }
    }

    #[tokio::test]
    async fn persists_state_resets_on_explicit_and_binding_change() {
        let dir1 = tempfile::tempdir().unwrap();
        let dir2 = tempfile::tempdir().unwrap();
        let sup = PythonReplSupervisor::new(4, Duration::from_secs(60))
            .with_interpreter_override(test_python());
        let cancel = CancellationToken::new();

        let out1 = sup
            .execute(
                req(
                    dir1.path(),
                    "agent:a1",
                    "att-1",
                    "bind-1",
                    "val = 10\nval * 3",
                ),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(out1.result.as_deref(), Some("30"));
        assert!(out1.reset_reason.is_none());

        let out2 = sup
            .execute(
                req(dir1.path(), "agent:a1", "att-1", "bind-1", "val + 5"),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(out2.result.as_deref(), Some("15"));

        // Explicit reset clears state
        let mut reset_req = req(
            dir1.path(),
            "agent:a1",
            "att-1",
            "bind-1",
            "'val' in globals()",
        );
        reset_req.reset = true;
        let out3 = sup.execute(reset_req, &cancel).await.unwrap();
        assert_eq!(out3.result.as_deref(), Some("False"));
        assert_eq!(out3.reset_reason.as_deref(), Some("explicit_reset"));

        // Binding change resets automatically
        let out4 = sup
            .execute(
                req(
                    dir2.path(),
                    "agent:a1",
                    "att-1",
                    "bind-2",
                    "import os; os.getcwd()",
                ),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(out4.reset_reason.as_deref(), Some("binding_changed"));
        assert!(out4.result.is_some());

        sup.shutdown_all().await;
    }

    #[tokio::test]
    async fn soft_timeout_preserves_variables_and_hard_timeout_restarts() {
        let dir = tempfile::tempdir().unwrap();
        let sup = PythonReplSupervisor::new(4, Duration::from_secs(60))
            .with_interpreter_override(test_python());
        let cancel = CancellationToken::new();

        sup.execute(
            req(dir.path(), "agent:t1", "att-1", "b1", "keep = 99"),
            &cancel,
        )
        .await
        .unwrap();

        let mut slow = req(
            dir.path(),
            "agent:t1",
            "att-1",
            "b1",
            "import asyncio\nawait asyncio.sleep(30)",
        );
        slow.timeout_s = 1;
        let timed_out = sup.execute(slow, &cancel).await.unwrap();
        assert!(
            timed_out
                .error
                .as_deref()
                .unwrap_or("")
                .contains("KeyboardInterrupt"),
            "unexpected timed_out output: {timed_out:?}"
        );

        for _ in 0..2 {
            let mut cpu = req(dir.path(), "agent:t1", "att-1", "b1", "while True: pass");
            cpu.timeout_s = 1;
            let interrupted = sup.execute(cpu, &cancel).await.unwrap();
            assert!(
                interrupted
                    .error
                    .as_deref()
                    .unwrap_or_default()
                    .contains("KeyboardInterrupt"),
                "{interrupted:?}"
            );
        }
        let exit = sup
            .execute(
                req(dir.path(), "agent:t1", "att-1", "b1", "raise SystemExit(2)"),
                &cancel,
            )
            .await
            .unwrap();
        assert!(exit
            .error
            .as_deref()
            .unwrap_or_default()
            .contains("SystemExit"));
        // Variables survive soft SIGINT timeout
        let after_soft = sup
            .execute(req(dir.path(), "agent:t1", "att-1", "b1", "keep"), &cancel)
            .await
            .unwrap();
        assert_eq!(after_soft.result.as_deref(), Some("99"));
        assert!(after_soft.reset_reason.is_none());

        // SIGINT-ignoring cell escalates to SIGKILL and sets reset_reason on next cell
        let mut stubborn = req(
            dir.path(),
            "agent:t1",
            "att-1",
            "b1",
            "import signal, time\nsignal.signal(signal.SIGINT, signal.SIG_IGN)\ntime.sleep(30)",
        );
        stubborn.timeout_s = 1;
        let killed = sup.execute(stubborn, &cancel).await.unwrap();
        assert!(killed
            .error
            .as_deref()
            .unwrap_or("")
            .contains("TimeoutError"));

        let after_hard = sup
            .execute(
                req(dir.path(), "agent:t1", "att-1", "b1", "'keep' in globals()"),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(after_hard.result.as_deref(), Some("False"));
        assert_eq!(
            after_hard.reset_reason.as_deref(),
            Some("killed_after_timeout")
        );

        sup.shutdown_all().await;
    }

    #[tokio::test]
    async fn busy_kernels_hold_capacity_until_cancellation_settles() {
        let dir = tempfile::tempdir().unwrap();
        let sup = PythonReplSupervisor::new(1, Duration::from_secs(60))
            .with_interpreter_override(test_python());
        let cancel = CancellationToken::new();
        let first = sup.execute(
            req(
                dir.path(),
                "owner",
                "a",
                "binding",
                "import time, pathlib; pathlib.Path('started').touch(); time.sleep(30)",
            ),
            &cancel,
        );
        let second = async {
            tokio::time::timeout(Duration::from_secs(10), async {
                while !dir.path().join("started").exists() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            let error = sup
                .execute(req(dir.path(), "owner", "b", "binding", "42"), &cancel)
                .await
                .unwrap_err();
            assert_eq!(
                error.kind,
                athena_core_control::FailureKind::ResourceExhausted
            );
            cancel.cancel();
        };
        let (outcome, ()) = tokio::join!(first, second);
        assert!(outcome.unwrap().error.unwrap().contains("CancelledError"));
        assert_eq!(sup.capacity.available_permits(), 1);
        sup.shutdown_all().await;
    }

    #[tokio::test]
    async fn cold_start_reservations_exclude_each_other() {
        let sup = PythonReplSupervisor::new(1, Duration::from_secs(60));
        let (first, second) = tokio::join!(sup.reserve_kernel(), sup.reserve_kernel());
        assert_ne!(first.is_ok(), second.is_ok());
    }

    #[tokio::test]
    async fn kernel_loss_after_execution_has_unknown_effects() {
        let dir = tempfile::tempdir().unwrap();
        let sup = PythonReplSupervisor::default().with_interpreter_override(test_python());
        let error = sup
            .execute(
                req(
                    dir.path(),
                    "owner",
                    "a",
                    "binding",
                    "import os; os._exit(1)",
                ),
                &CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(
            error.certainty,
            athena_core_control::FailureCertainty::Unknown
        );
        assert!(!error.retryable);
    }

    #[tokio::test]
    async fn display_budget_preserves_a_prefix_and_the_terminal_result() {
        let dir = tempfile::tempdir().unwrap();
        let sup = PythonReplSupervisor::default().with_interpreter_override(test_python());
        let mut request = req(
            dir.path(),
            "owner",
            "a",
            "binding",
            "for i in range(5): emit({'text/plain': 'x' * (13 * 1024 * 1024)})\nemit({'text/plain': 'tail'})\n42",
        );
        request.timeout_s = DEFAULT_CELL_TIMEOUT_S;
        let output = sup
            .execute(request, &CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(output.result.as_deref(), Some("42"));
        assert!(output.display_outputs_truncated);
        assert_eq!(output.display_outputs.len(), 4);
        assert!(prost::Message::encoded_len(&output) < ENDPOINT_GATEWAY_MAX_PAYLOAD_BYTES);
        sup.shutdown_all().await;
    }

    #[tokio::test]
    async fn failed_starts_do_not_retain_slots() {
        let dir = tempfile::tempdir().unwrap();
        let sup =
            PythonReplSupervisor::default().with_interpreter_override(dir.path().join("absent"));
        for i in 0..100 {
            assert!(sup
                .execute(
                    req(dir.path(), &format!("agent:{i}"), "att", "binding", "1"),
                    &CancellationToken::new()
                )
                .await
                .is_err());
        }
        assert!(sup.slots.lock().await.is_empty());
    }

    #[tokio::test]
    async fn lru_eviction_and_idle_reaping_work() {
        let dir = tempfile::tempdir().unwrap();
        let sup = PythonReplSupervisor::new(1, Duration::from_millis(50))
            .with_interpreter_override(test_python());
        let cancel = CancellationToken::new();

        sup.execute(req(dir.path(), "agent:1", "att-1", "b1", "x = 1"), &cancel)
            .await
            .unwrap();
        // Second kernel evicts the first (max_kernels = 1)
        sup.execute(req(dir.path(), "agent:2", "att-1", "b1", "y = 2"), &cancel)
            .await
            .unwrap();

        let back = sup
            .execute(
                req(dir.path(), "agent:1", "att-1", "b1", "'x' in globals()"),
                &cancel,
            )
            .await
            .unwrap();
        assert_eq!(back.result.as_deref(), Some("False"));
        assert_eq!(back.reset_reason.as_deref(), Some("evicted_idle"));

        tokio::time::timeout(Duration::from_secs(3), async {
            while sup.capacity.available_permits() == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("idle kernel must exit without another request");
        let reaped = sup
            .execute(req(dir.path(), "agent:1", "att-1", "b1", "1 + 1"), &cancel)
            .await
            .unwrap();
        assert_eq!(reaped.result.as_deref(), Some("2"));
        assert_eq!(reaped.reset_reason.as_deref(), Some("idle_reaped"));

        sup.shutdown_all().await;
    }
}
