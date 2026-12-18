use std::{
    collections::VecDeque,
    io,
    path::{Component, Path, PathBuf},
    process::Stdio,
};

use athena_proto::{
    common::v1::Failure,
    discovery::v1::{BlockConfigEntry, BlockRegistry, DiscoveryIssue},
    runtime::scanner::v1::{scanner_frame, ScanRequest, ScannerFrame, ScannerHello},
};
use nix::{
    sys::signal::{killpg, Signal},
    unistd::Pid,
};
use prost::Message;
use thiserror::Error;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    process::{Child, Command},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub use super::admission::{
    BLOCK_CONFIG_CODEC, BLOCK_CONFIG_MEDIA_TYPE, BLOCK_CONFIG_SCHEMA_URI,
    DISCOVERY_REGISTRY_REVISION,
};
use super::{ScannerConfig, SupportedLanguageRegistry};

mod container;

#[cfg(test)]
use std::time::Duration;

pub const SCANNER_PROTOCOL_REVISION: u32 = 8;
pub const SCANNER_REQUEST_LIMIT_BYTES: usize = 8 * 1024 * 1024;
pub const SCANNER_RESULT_LIMIT_BYTES: usize = 64 * 1024 * 1024;
pub const SCANNER_STDERR_TAIL_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone)]
pub struct PreparedScanner {
    pub config: ScannerConfig,
    pub image: Option<String>,
    pub startup_deadline: tokio::time::Instant,
}

#[derive(Debug, Clone)]
pub struct ScannerCommandOwner {
    pub supervisor: crate::lifecycle::ResourceSupervisor,
    pub command_id: String,
    pub generation: u64,
}

#[derive(Debug, Clone)]
pub struct ScannerRunRequest {
    pub container_owner: Option<ScannerCommandOwner>,
    pub workspace_path: PathBuf,
    pub scan_paths: Option<Vec<String>>,
    pub exclude_paths: Vec<String>,
    pub candidate_paths: Vec<String>,
    pub resolved_image: Option<String>,
    pub startup_deadline: Option<tokio::time::Instant>,
}

#[derive(Debug, Clone)]
pub struct ScannerRunResult {
    pub request_id: Uuid,
    pub language: String,
    pub sdk_version: String,
    pub registry: BlockRegistry,
    pub block_configs: Vec<BlockConfigEntry>,
    pub issues: Vec<DiscoveryIssue>,
    pub stderr_tail: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScannerRunErrorCode {
    UnsupportedLanguage,
    InvalidInterpreter,
    InterpreterNotFound,
    SdkUnavailable,
    ProcessStartFailed,
    EnvironmentUnavailable,
    ProtocolMismatch,
    InvalidFrame,
    RequestTooLarge,
    ResultTooLarge,
    InvalidOutput,
    ScannerFailed,
    StartupTimeout,
    ScanTimeout,
    Cancelled,
    Io,
}

#[derive(Debug, Error)]
#[error("{message}")]
pub struct ScannerRunError {
    pub code: ScannerRunErrorCode,
    pub language: String,
    pub message: String,
    pub interpreter: Option<String>,
    pub stderr_tail: String,
    pub exit_code: Option<i32>,
    pub scanner_failure_code: Option<String>,
}

impl ScannerRunError {
    fn new(
        code: ScannerRunErrorCode,
        language: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            language: language.into(),
            message: message.into(),
            interpreter: None,
            stderr_tail: String::new(),
            exit_code: None,
            scanner_failure_code: None,
        }
    }

    fn with_process_context(
        mut self,
        interpreter: &str,
        stderr_tail: String,
        exit_code: Option<i32>,
    ) -> Self {
        self.interpreter = Some(interpreter.to_owned());
        self.stderr_tail = stderr_tail;
        self.exit_code = exit_code;
        self
    }
}

#[derive(Debug, Clone)]
pub struct ScannerRunner {
    supported_languages: SupportedLanguageRegistry,
}

impl ScannerRunner {
    pub fn new() -> Self {
        Self {
            supported_languages: SupportedLanguageRegistry::default(),
        }
    }

    pub async fn run(
        &self,
        scanner: &ScannerConfig,
        request: ScannerRunRequest,
        cancellation: CancellationToken,
    ) -> Result<ScannerRunResult, ScannerRunError> {
        let startup_deadline = request
            .startup_deadline
            .unwrap_or_else(|| tokio::time::Instant::now() + scanner.startup_timeout);
        let workspace_path = request.workspace_path.canonicalize().map_err(|error| {
            ScannerRunError::new(
                ScannerRunErrorCode::Io,
                &scanner.language,
                format!("could not resolve scanner workspace: {error}"),
            )
        })?;
        if (scanner.image.is_some() || scanner.image_spec.is_some())
            && request.resolved_image.is_none()
        {
            return Err(ScannerRunError::new(ScannerRunErrorCode::EnvironmentUnavailable, &scanner.language,
                "scanner image_spec has no registered build; build the attachment scanner image first"));
        }
        let execution_root = if request.resolved_image.is_some() {
            PathBuf::from(container::WORKSPACE)
        } else {
            workspace_path.clone()
        };
        let invocation = self
            .invocation(scanner, &execution_root)
            .map_err(|mut error| {
                error.interpreter = scanner.interpreter.clone();
                error
            })?;
        let executable = &invocation.command[0];
        let mut container = None;
        let mut command = if let Some(image) = &request.resolved_image {
            let owner = request.container_owner.as_ref().ok_or_else(|| {
                ScannerRunError::new(
                    ScannerRunErrorCode::EnvironmentUnavailable,
                    &scanner.language,
                    "container scanner has no durable command owner",
                )
            })?;
            let owned = container::ScannerContainer::prepare(
                owner,
                image,
                scanner,
                startup_deadline,
                &cancellation,
            )
            .await?;
            let command = owned.command(image, scanner, &workspace_path, &invocation);
            container = Some(owned);
            command
        } else {
            let mut command = Command::new(executable);
            command
                .args(&invocation.command[1..])
                .current_dir(&workspace_path)
                .env_clear()
                .envs(crate::process_environment::user_code_process_environment())
                .env("PYTHONDONTWRITEBYTECODE", "1");
            command
        };
        command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        // Repository imports can launch descendants. A dedicated process group
        // lets every exit path reap the complete disposable scanner tree.
        unsafe {
            command.pre_exec(|| {
                if libc::setpgid(0, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn().map_err(|error| {
            let code = if error.kind() == std::io::ErrorKind::NotFound {
                ScannerRunErrorCode::InterpreterNotFound
            } else {
                ScannerRunErrorCode::ProcessStartFailed
            };
            ScannerRunError::new(
                code,
                &scanner.language,
                format!("could not start scanner interpreter '{executable}': {error}"),
            )
            .with_process_context(&invocation.interpreter, String::new(), None)
        })?;
        let process_group_id = child
            .id()
            .and_then(|pid| i32::try_from(pid).ok())
            .ok_or_else(|| {
                ScannerRunError::new(
                    ScannerRunErrorCode::ProcessStartFailed,
                    &scanner.language,
                    "scanner process started without a process-group identity",
                )
                .with_process_context(&invocation.interpreter, String::new(), None)
            })?;
        let mut process_group_guard = ScannerProcessGroupGuard::new(process_group_id);
        let stderr = child
            .stderr
            .take()
            .expect("scanner stderr configured as a pipe");
        let stderr_task = tokio::spawn(capture_stderr_tail(stderr));

        let request_id = Uuid::new_v4();
        let mut scan_deadline = None;
        let exchange = self.exchange(
            &mut child,
            scanner,
            request_id,
            execution_root,
            request.scan_paths,
            request.exclude_paths,
            request.candidate_paths,
            startup_deadline,
            &mut scan_deadline,
        );
        let outcome = tokio::select! {
            _ = cancellation.cancelled() => {
                Err(ScannerRunError::new(
                    ScannerRunErrorCode::Cancelled,
                    &scanner.language,
                    "scanner was cancelled",
                ))
            }
            outcome = exchange => outcome,
        };

        let (outcome, status) = if outcome.is_err() {
            terminate_scanner_processes(process_group_id, &mut child);
            (outcome, child.wait().await.ok())
        } else {
            let deadline = scan_deadline.expect("completed exchange has a scan deadline");
            let wait_outcome = tokio::select! {
                _ = cancellation.cancelled() => {
                    Err(ScannerRunError::new(
                        ScannerRunErrorCode::Cancelled,
                        &scanner.language,
                        "scanner was cancelled",
                    ))
                }
                _ = tokio::time::sleep_until(deadline) => {
                    Err(ScannerRunError::new(
                        ScannerRunErrorCode::ScanTimeout,
                        &scanner.language,
                        format!("scanner scan timed out after {}s", scanner.scan_timeout.as_secs_f64()),
                    ))
                }
                status = child.wait() => {
                    status.map_err(|error| ScannerRunError::new(
                        ScannerRunErrorCode::Io,
                        &scanner.language,
                        format!("could not wait for scanner process: {error}"),
                    ))
                }
            };
            match wait_outcome {
                Ok(status) => (outcome, Some(status)),
                Err(error) => {
                    terminate_scanner_processes(process_group_id, &mut child);
                    (Err(error), child.wait().await.ok())
                }
            }
        };
        // A repository import may leave a descendant alive even after the
        // scanner process exits successfully. Close the entire disposable
        // group before waiting for inherited stderr handles to reach EOF.
        terminate_scanner_processes(process_group_id, &mut child);
        process_group_guard.disarm();
        if let Some(container) = &container {
            // Failed cleanup remains durable even when the scan itself was cancelled.
            if let Err(error) = container.cleanup().await {
                tracing::warn!(%error, "scanner container cleanup retained for recovery");
            }
        }
        let stderr_tail = join_stderr(stderr_task).await;
        let process_failed = status.as_ref().is_some_and(|status| !status.success());
        let exit_code = status.and_then(|status| status.code());

        match outcome {
            Ok(ExchangeOutcome::Result {
                sdk_version,
                registry,
                block_configs,
                issues,
            }) => {
                if !status.is_some_and(|status| status.success()) {
                    return Err(ScannerRunError::new(
                        ScannerRunErrorCode::ScannerFailed,
                        &scanner.language,
                        format!(
                            "scanner exited without success after returning a result{}",
                            exit_code
                                .map(|code| format!(" (exit code {code})"))
                                .unwrap_or_default()
                        ),
                    )
                    .with_process_context(
                        &invocation.interpreter,
                        stderr_tail,
                        exit_code,
                    ));
                }
                Ok(ScannerRunResult {
                    request_id,
                    language: scanner.language.clone(),
                    sdk_version,
                    registry,
                    block_configs,
                    issues,
                    stderr_tail,
                })
            }
            Ok(ExchangeOutcome::Failure { failure }) => {
                let run_error_code = match failure.code.as_str() {
                    "sdk_unavailable" => ScannerRunErrorCode::SdkUnavailable,
                    "protocol_mismatch" => ScannerRunErrorCode::ProtocolMismatch,
                    _ => ScannerRunErrorCode::ScannerFailed,
                };
                let mut error =
                    ScannerRunError::new(run_error_code, &scanner.language, failure.message)
                        .with_process_context(&invocation.interpreter, stderr_tail, exit_code);
                error.scanner_failure_code = Some(failure.code);
                Err(error)
            }
            Err(mut error) => {
                if process_failed && error.code == ScannerRunErrorCode::InvalidFrame {
                    error.code = ScannerRunErrorCode::SdkUnavailable;
                    error.message = format!(
                        "{} Workspace SDK scanner did not start from the configured repository environment",
                        scanner.language
                    );
                }
                Err(error.with_process_context(&invocation.interpreter, stderr_tail, exit_code))
            }
        }
    }

    fn invocation(
        &self,
        scanner: &ScannerConfig,
        workspace_path: &Path,
    ) -> Result<ScannerInvocation, ScannerRunError> {
        let Some(supported) = self.supported_languages.get(&scanner.language) else {
            return Err(ScannerRunError::new(
                ScannerRunErrorCode::UnsupportedLanguage,
                &scanner.language,
                format!(
                    "scanner language '{}' is not supported by this endpoint",
                    scanner.language
                ),
            ));
        };
        let interpreter = scanner
            .interpreter
            .as_deref()
            .unwrap_or(&supported.default_interpreter);
        let mut command = parse_interpreter_argv(interpreter).map_err(|message| {
            ScannerRunError::new(
                ScannerRunErrorCode::InvalidInterpreter,
                &scanner.language,
                message,
            )
        })?;
        let executable = command
            .first_mut()
            .expect("interpreter parser returns a non-empty argv");
        let executable_path = Path::new(executable);
        if scanner.interpreter.is_some()
            && !executable_path.is_absolute()
            && executable_has_path_component(executable_path)
        {
            *executable = workspace_path.join(&*executable).display().to_string();
        }
        command.extend(supported.invocation_suffix.iter().cloned());
        Ok(ScannerInvocation {
            command,
            interpreter: interpreter.to_owned(),
        })
    }

    async fn exchange(
        &self,
        child: &mut Child,
        scanner: &ScannerConfig,
        request_id: Uuid,
        workspace_path: PathBuf,
        scan_paths: Option<Vec<String>>,
        exclude_paths: Vec<String>,
        candidate_paths: Vec<String>,
        startup_deadline: tokio::time::Instant,
        scan_deadline: &mut Option<tokio::time::Instant>,
    ) -> Result<ExchangeOutcome, ScannerRunError> {
        let mut stdin = child
            .stdin
            .take()
            .expect("scanner stdin configured as a pipe");
        let mut stdout = child
            .stdout
            .take()
            .expect("scanner stdout configured as a pipe");

        let hello = tokio::time::timeout_at(
            startup_deadline,
            read_frame(&mut stdout, SCANNER_REQUEST_LIMIT_BYTES),
        )
        .await
        .map_err(|_| {
            ScannerRunError::new(
                ScannerRunErrorCode::StartupTimeout,
                &scanner.language,
                format!(
                    "scanner startup timed out after {}s",
                    scanner.startup_timeout.as_secs_f64()
                ),
            )
        })?
        .map_err(|error| frame_error(&scanner.language, error))?;
        let Some(scanner_frame::Body::Hello(hello)) = hello.body else {
            return Err(ScannerRunError::new(
                ScannerRunErrorCode::ProtocolMismatch,
                &scanner.language,
                "scanner must send ScannerHello as its first frame",
            ));
        };
        validate_scanner_hello(&hello, &scanner.language)?;

        let deadline = tokio::time::Instant::now() + scanner.scan_timeout;
        *scan_deadline = Some(deadline);
        tokio::time::timeout_at(deadline, async {
            let request_id_text = request_id.to_string();
            write_frame(
                &mut stdin,
                &ScannerFrame {
                    body: Some(scanner_frame::Body::Request(ScanRequest {
                        request_id: request_id_text.clone(),
                        workspace_path: workspace_path.display().to_string(),
                        scan_paths: scan_paths.unwrap_or_default(),
                        candidate_paths,
                        extensions: scanner.extensions.iter().cloned().collect(),
                        exclude_paths,
                    })),
                },
                SCANNER_REQUEST_LIMIT_BYTES,
            )
            .await
            .map_err(|error| frame_error(&scanner.language, error))?;
            drop(stdin);

            let response = read_frame(&mut stdout, SCANNER_RESULT_LIMIT_BYTES)
                .await
                .map_err(|error| frame_error(&scanner.language, error))?;
            match response.body {
                Some(scanner_frame::Body::Result(result)) => {
                    if result.request_id != request_id_text {
                        return Err(ScannerRunError::new(
                            ScannerRunErrorCode::ProtocolMismatch,
                            &scanner.language,
                            "scanner result request_id does not match the active request",
                        ));
                    }
                    let registry = super::admission::validate_registry(
                        result.block_registry,
                        &scanner.language,
                    )
                    .map_err(|message| invalid_output(&scanner.language, message))?;
                    super::admission::validate_discovery_details(
                        &result.block_configs,
                        &result.issues,
                        &registry,
                        &scanner.language,
                    )
                    .map_err(|message| invalid_output(&scanner.language, message))?;
                    Ok(ExchangeOutcome::Result {
                        sdk_version: hello.sdk_version,
                        registry,
                        block_configs: result.block_configs,
                        issues: result.issues,
                    })
                }
                Some(scanner_frame::Body::Failed(failed)) => {
                    if failed.request_id != request_id_text && !failed.request_id.is_empty() {
                        return Err(ScannerRunError::new(
                            ScannerRunErrorCode::ProtocolMismatch,
                            &scanner.language,
                            "scanner failure request_id does not match the active request",
                        ));
                    }
                    let Some(failure) = failed.failure else {
                        return Err(ScannerRunError::new(
                            ScannerRunErrorCode::InvalidOutput,
                            &scanner.language,
                            "scanner returned an incomplete ScanFailed frame",
                        ));
                    };
                    if crate::failure_projection::decode_failure(failure.clone()).is_err() {
                        return Err(ScannerRunError::new(
                            ScannerRunErrorCode::InvalidOutput,
                            &scanner.language,
                            "scanner returned an incomplete ScanFailed frame",
                        ));
                    }
                    Ok(ExchangeOutcome::Failure { failure })
                }
                _ => Err(ScannerRunError::new(
                    ScannerRunErrorCode::ProtocolMismatch,
                    &scanner.language,
                    "scanner must return exactly one ScanResult or ScanFailed frame",
                )),
            }
        })
        .await
        .map_err(|_| {
            ScannerRunError::new(
                ScannerRunErrorCode::ScanTimeout,
                &scanner.language,
                format!(
                    "scanner scan timed out after {}s",
                    scanner.scan_timeout.as_secs_f64()
                ),
            )
        })?
    }
}

fn validate_scanner_hello(
    hello: &ScannerHello,
    configured_language: &str,
) -> Result<(), ScannerRunError> {
    if hello.protocol_revision != SCANNER_PROTOCOL_REVISION {
        return Err(ScannerRunError::new(
            ScannerRunErrorCode::ProtocolMismatch,
            configured_language,
            format!(
                "scanner protocol revision {} does not match required revision {}",
                hello.protocol_revision, SCANNER_PROTOCOL_REVISION
            ),
        ));
    }
    if hello.language != configured_language {
        return Err(ScannerRunError::new(
            ScannerRunErrorCode::ProtocolMismatch,
            configured_language,
            format!(
                "scanner language '{}' does not match configured language '{}'",
                hello.language, configured_language
            ),
        ));
    }
    if hello.sdk_version.trim().is_empty() {
        return Err(ScannerRunError::new(
            ScannerRunErrorCode::ProtocolMismatch,
            configured_language,
            "scanner hello omitted sdk_version",
        ));
    }
    Ok(())
}

#[derive(Debug)]
struct ScannerProcessGroupGuard {
    process_group_id: Option<i32>,
}

impl ScannerProcessGroupGuard {
    fn new(process_group_id: i32) -> Self {
        Self {
            process_group_id: Some(process_group_id),
        }
    }

    fn disarm(&mut self) {
        self.process_group_id = None;
    }
}

impl Drop for ScannerProcessGroupGuard {
    fn drop(&mut self) {
        if let Some(process_group_id) = self.process_group_id {
            let _ = killpg(Pid::from_raw(process_group_id), Signal::SIGKILL);
        }
    }
}

fn terminate_scanner_processes(process_group_id: i32, child: &mut Child) {
    let _ = killpg(Pid::from_raw(process_group_id), Signal::SIGKILL);
    let _ = child.start_kill();
}

#[derive(Debug)]
struct ScannerInvocation {
    command: Vec<String>,
    interpreter: String,
}

#[derive(Debug)]
enum ExchangeOutcome {
    Result {
        sdk_version: String,
        registry: BlockRegistry,
        block_configs: Vec<BlockConfigEntry>,
        issues: Vec<DiscoveryIssue>,
    },
    Failure {
        failure: Failure,
    },
}

#[derive(Debug, Error)]
enum FrameIoError {
    #[error("scanner frame stream ended")]
    Eof,
    #[error("scanner frame length is malformed")]
    MalformedLength,
    #[error("scanner frame payload is truncated")]
    TruncatedPayload,
    #[error("scanner frame is {actual} bytes; limit is {limit} bytes")]
    TooLarge { actual: usize, limit: usize },
    #[error("scanner frame IO failed: {0}")]
    Io(#[from] std::io::Error),
    #[error("scanner frame is not valid Protobuf: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("scanner frame encoding failed: {0}")]
    Encode(#[from] prost::EncodeError),
}

async fn read_frame(
    reader: &mut (impl AsyncRead + Unpin),
    limit_bytes: usize,
) -> Result<ScannerFrame, FrameIoError> {
    let length = read_varint(reader).await?;
    let length = usize::try_from(length).map_err(|_| FrameIoError::TooLarge {
        actual: usize::MAX,
        limit: limit_bytes,
    })?;
    if length > limit_bytes {
        return Err(FrameIoError::TooLarge {
            actual: length,
            limit: limit_bytes,
        });
    }
    let mut payload = vec![0_u8; length];
    match reader.read_exact(&mut payload).await {
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Err(FrameIoError::TruncatedPayload);
        }
        Err(error) => return Err(FrameIoError::Io(error)),
    }
    Ok(ScannerFrame::decode(payload.as_slice())?)
}

async fn write_frame(
    writer: &mut (impl AsyncWrite + Unpin),
    frame: &ScannerFrame,
    limit_bytes: usize,
) -> Result<(), FrameIoError> {
    let payload_len = frame.encoded_len();
    if payload_len > limit_bytes {
        return Err(FrameIoError::TooLarge {
            actual: payload_len,
            limit: limit_bytes,
        });
    }
    let mut payload = Vec::with_capacity(payload_len + 10);
    frame.encode_length_delimited(&mut payload)?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(())
}

async fn read_varint(reader: &mut (impl AsyncRead + Unpin)) -> Result<u64, FrameIoError> {
    let mut value = 0_u64;
    for shift in (0..70).step_by(7) {
        let mut byte = [0_u8; 1];
        match reader.read_exact(&mut byte).await {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof && shift == 0 => {
                return Err(FrameIoError::Eof);
            }
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(FrameIoError::MalformedLength);
            }
            Err(error) => return Err(FrameIoError::Io(error)),
        }
        value |= u64::from(byte[0] & 0x7f) << shift;
        if byte[0] & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(FrameIoError::MalformedLength)
}

fn frame_error(language: &str, error: FrameIoError) -> ScannerRunError {
    let code = match error {
        FrameIoError::TooLarge { limit, .. } if limit == SCANNER_REQUEST_LIMIT_BYTES => {
            ScannerRunErrorCode::RequestTooLarge
        }
        FrameIoError::TooLarge { .. } => ScannerRunErrorCode::ResultTooLarge,
        FrameIoError::Io(_) => ScannerRunErrorCode::Io,
        _ => ScannerRunErrorCode::InvalidFrame,
    };
    ScannerRunError::new(code, language, error.to_string())
}

async fn capture_stderr_tail(mut stderr: impl AsyncRead + Unpin) -> String {
    let mut tail = VecDeque::with_capacity(SCANNER_STDERR_TAIL_BYTES);
    let mut buffer = [0_u8; 8192];
    loop {
        match stderr.read(&mut buffer).await {
            Ok(0) | Err(_) => break,
            Ok(count) => {
                tail.extend(buffer[..count].iter().copied());
                while tail.len() > SCANNER_STDERR_TAIL_BYTES {
                    tail.pop_front();
                }
            }
        }
    }
    String::from_utf8_lossy(&tail.into_iter().collect::<Vec<_>>()).into_owned()
}

async fn join_stderr(task: JoinHandle<String>) -> String {
    task.await.unwrap_or_default()
}

fn executable_has_path_component(executable: &Path) -> bool {
    executable.components().count() > 1
        || executable
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
}

fn parse_interpreter_argv(interpreter: &str) -> Result<Vec<String>, String> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;
    let mut in_token = false;

    for character in interpreter.trim().chars() {
        if character == '\0' {
            return Err("scanner interpreter must not contain NUL".to_owned());
        }
        if escaped {
            current.push(character);
            in_token = true;
            escaped = false;
            continue;
        }
        if character == '\\' {
            escaped = true;
            in_token = true;
            continue;
        }
        if let Some(quote_char) = quote {
            if character == quote_char {
                quote = None;
            } else {
                current.push(character);
            }
            in_token = true;
            continue;
        }
        if character == '\'' || character == '"' {
            quote = Some(character);
            in_token = true;
            continue;
        }
        if character.is_whitespace() {
            if in_token {
                parts.push(std::mem::take(&mut current));
                in_token = false;
            }
            continue;
        }
        current.push(character);
        in_token = true;
    }
    if escaped {
        return Err("scanner interpreter contains trailing escape".to_owned());
    }
    if quote.is_some() {
        return Err("scanner interpreter contains unterminated quote".to_owned());
    }
    if in_token {
        parts.push(current);
    }
    if parts.is_empty() || parts.first().is_some_and(|part| part.is_empty()) {
        return Err("scanner interpreter must be a non-empty command".to_owned());
    }
    Ok(parts)
}

fn invalid_output(language: &str, message: impl Into<String>) -> ScannerRunError {
    ScannerRunError::new(ScannerRunErrorCode::InvalidOutput, language, message)
}

#[cfg(test)]
mod tests;
