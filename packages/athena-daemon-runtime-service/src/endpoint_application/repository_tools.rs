use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::{self, Write},
    path::{Component, Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use athena_core_control::{FailureCertainty, FailureKind};
use athena_proto::{
    codecs::{
        JSON_MEDIA_TYPE as REPOSITORY_TOOL_DOCUMENT_MEDIA_TYPE,
        REPOSITORY_TOOL_DOCUMENT as REPOSITORY_TOOL_DOCUMENT_CODEC,
    },
    value::v1::{encoded_value, EncodedValue},
};
use nix::{
    sys::signal::{killpg, Signal},
    unistd::Pid,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::Command,
};
use tokio_util::sync::CancellationToken;

use super::{
    files::{read_workspace_file, resolve_workspace_path},
    git::GitRunner,
    ApplicationResult, EndpointApplicationError,
};
use crate::process_environment::repository_process_environment;

const MAX_DOCUMENT_BYTES: usize = 8 * 1024 * 1024;
const MAX_FILE_BYTES: u64 = 64 * 1024 * 1024;
const MAX_COMMAND_PARTS: usize = 128;
const MAX_COMMAND_BYTES: usize = 64 * 1024;
const MAX_COMMAND_OUTPUT_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_COMMAND_TIMEOUT_SECONDS: u64 = 120;
const MAX_COMMAND_TIMEOUT_SECONDS: u64 = 900;
const PATCH_JOURNAL_VERSION: u32 = 1;
const PATCH_JOURNAL_DIRECTORY: &str = "athena/repository-tool-transactions";
const MAX_PATCH_FILES: usize = 256;
const MAX_PATCH_TEXT_BYTES: usize = 8 * 1024 * 1024;
const MAX_PATCH_TRANSACTION_BYTES: usize = 128 * 1024 * 1024;
const MAX_PATCH_JOURNAL_BYTES: u64 = 16 * 1024 * 1024;
const MAX_PATCH_DIFF_BYTES: usize = 1024 * 1024;

#[derive(Debug)]
pub(super) struct RepositoryToolOutput {
    pub content: EncodedValue,
    pub metadata: Option<EncodedValue>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PatchJournalState {
    Prepared,
    Applied,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PatchOperationKind {
    Add,
    Update,
    Delete,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchJournalOperation {
    index: usize,
    kind: PatchOperationKind,
    source_relative_path: String,
    target_relative_path: String,
    old_sha256: Option<String>,
    new_sha256: Option<String>,
    unix_mode: Option<u32>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchJournal {
    version: u32,
    workspace_id: String,
    command_id: String,
    state: PatchJournalState,
    operations: Vec<PatchJournalOperation>,
    content: Value,
    metadata: Value,
}

#[derive(Debug)]
struct PreparedPatchOperation {
    journal: PatchJournalOperation,
    old_content: String,
    new_content: String,
}

mod patch;

use patch::apply_patch;
pub(super) use patch::recover_patch_transactions;

pub(super) async fn execute(
    root: &Path,
    git: &GitRunner,
    git_dir: &Path,
    workspace_id: &str,
    command_id: &str,
    canonical_remote_name: &str,
    tool_name: &str,
    encoded_parameters: Option<EncodedValue>,
    cancellation: &CancellationToken,
) -> ApplicationResult<RepositoryToolOutput> {
    if tool_name.trim() != tool_name || tool_name.is_empty() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool",
            "repository tool_name must be non-empty and trimmed",
        ));
    }
    let parameters = decode_document(encoded_parameters, "repository tool parameters")?;
    let parameters = parameters.as_object().ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_parameters",
            "repository tool parameters must be a JSON object",
        )
    })?;
    let working_directory = working_directory(root, parameters)?;
    let (content, metadata) = match tool_name {
        "apply_patch" => apply_patch(
            root,
            git_dir,
            workspace_id,
            command_id,
            &working_directory,
            parameters,
        )?,
        "run_command" => run_command(root, &working_directory, parameters, cancellation)
            .await
            .map_err(repository_command_failure)?,
        "git_status" => git_status(root, git, canonical_remote_name, cancellation).await?,
        _ => {
            return Err(EndpointApplicationError::known_invalid_argument(
                "unsupported_repository_tool",
                format!("unsupported repository tool: {tool_name}"),
            ));
        }
    };
    let encode_result = || -> ApplicationResult<RepositoryToolOutput> {
        Ok(RepositoryToolOutput {
            content: encode_document(&content)?,
            metadata: metadata.as_ref().map(encode_document).transpose()?,
        })
    };
    if tool_name == "run_command" {
        encode_result().map_err(repository_command_outcome_ambiguous)
    } else {
        encode_result()
    }
}

fn repository_command_outcome_ambiguous(
    error: crate::endpoint_runtime::EndpointApplicationError,
) -> crate::endpoint_runtime::EndpointApplicationError {
    if error.certainty == athena_core_control::FailureCertainty::Unknown {
        return error;
    }
    EndpointApplicationError::outcome_unknown(
        FailureKind::Unavailable,
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
        format!("repository command outcome could not be encoded exactly: {error}"),
        true,
    )
}

pub(super) fn repository_command_failure(
    error: crate::endpoint_runtime::EndpointApplicationError,
) -> crate::endpoint_runtime::EndpointApplicationError {
    if matches!(
        error.code.as_str(),
        "cancelled" | "repository_command_timeout" | "repository_command_io_failed"
    ) {
        error.with_certainty(FailureCertainty::Unknown)
    } else {
        error
    }
}

async fn run_command(
    root: &Path,
    working_directory: &Path,
    parameters: &Map<String, Value>,
    cancellation: &CancellationToken,
) -> ApplicationResult<(Value, Option<Value>)> {
    let command = parameters
        .get("command")
        .and_then(Value::as_array)
        .filter(|command| !command.is_empty() && command.len() <= MAX_COMMAND_PARTS)
        .ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_repository_tool_parameters",
                format!("command must contain 1 to {MAX_COMMAND_PARTS} argv strings"),
            )
        })?
        .iter()
        .map(|part| {
            part.as_str()
                .filter(|part| !part.is_empty() && !part.contains('\0'))
                .map(str::to_owned)
                .ok_or_else(|| {
                    EndpointApplicationError::known_invalid_argument(
                        "invalid_repository_tool_parameters",
                        "command must contain only non-empty strings without NUL bytes",
                    )
                })
        })
        .collect::<ApplicationResult<Vec<_>>>()?;
    if command.iter().map(String::len).sum::<usize>() > MAX_COMMAND_BYTES {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_parameters",
            format!("command argv exceeds {MAX_COMMAND_BYTES} bytes"),
        ));
    }
    let workdir = resolve_tool_path(
        root,
        working_directory,
        optional_string(parameters, "workdir")?.unwrap_or("."),
        true,
    )?;
    if !workdir.is_dir() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_workdir",
            "repository command workdir must be a directory",
        ));
    }
    // Capture result identity before the child starts. The command is allowed
    // to rename or delete its own materialization, so deriving this after
    // execution could turn a successful mutation into an ordinary I/O error.
    let workdir_metadata = repo_relative(root, &workdir)?;
    let timeout_seconds =
        optional_u64(parameters, "timeout_seconds")?.unwrap_or(DEFAULT_COMMAND_TIMEOUT_SECONDS);
    if !(1..=MAX_COMMAND_TIMEOUT_SECONDS).contains(&timeout_seconds) {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_timeout",
            format!("timeout_seconds must be between 1 and {MAX_COMMAND_TIMEOUT_SECONDS}"),
        ));
    }

    let result = run_process(
        &workdir,
        &command,
        repository_process_environment(),
        Duration::from_secs(timeout_seconds),
        cancellation,
    )
    .await?;
    Ok((
        Value::String(result.summary()),
        Some(json!({
            "command": command,
            "workdir": workdir_metadata,
            "exit_code": result.exit_code,
            "stdout": result.stdout,
            "stderr": result.stderr,
            "stdout_truncated": result.stdout_truncated,
            "stderr_truncated": result.stderr_truncated,
        })),
    ))
}

pub(super) struct ProcessResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

impl ProcessResult {
    pub(super) fn summary(&self) -> String {
        let mut summary = format!("Exit code {}", self.exit_code);
        if !self.stderr.is_empty() {
            summary.push_str(&format!("\nSTDERR:\n{}", self.stderr));
        }
        if !self.stdout.is_empty() {
            summary.push_str(&format!("\nSTDOUT:\n{}", self.stdout));
        }
        summary
    }
}

/// Shared bounded-output, process-group runner. Invocation owners validate
/// their budgets; image builds are not subject to the shell tool's ceiling.
pub(super) async fn run_process(
    workdir: &Path,
    command: &[String],
    environment: BTreeMap<String, String>,
    timeout: Duration,
    cancellation: &CancellationToken,
) -> ApplicationResult<ProcessResult> {
    if cancellation.is_cancelled() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "cancelled",
            "repository command was cancelled before launch",
        ));
    }
    let mut process = Command::new(&command[0]);
    process
        .args(&command[1..])
        .current_dir(&workdir)
        .env_clear()
        .envs(environment)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    unsafe {
        process.pre_exec(|| {
            if libc::setpgid(0, 0) == -1 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child = process.spawn().map_err(|error| {
        EndpointApplicationError::known_unavailable(
            "repository_command_start_failed",
            format!("could not start repository command: {error}"),
        )
    })?;
    let process_group_id = child
        .id()
        .and_then(|pid| i32::try_from(pid).ok())
        .ok_or_else(|| {
            EndpointApplicationError::known_unavailable(
                "repository_command_start_failed",
                "repository command started without a process-group identity",
            )
        })?;
    let stdout_task = tokio::spawn(read_bounded_output(
        child.stdout.take().expect("piped stdout"),
    ));
    let stderr_task = tokio::spawn(read_bounded_output(
        child.stderr.take().expect("piped stderr"),
    ));
    let mut process_group = ProcessGroupGuard::new(process_group_id);
    let status = tokio::select! {
        _ = cancellation.cancelled() => {
            process_group.terminate();
            let _ = child.wait().await;
            let _ = stdout_task.await;
            let _ = stderr_task.await;
            return Err(EndpointApplicationError::known_failed_precondition(
                           "cancelled",
                           "repository command was cancelled",
                       ));
        }
        _ = tokio::time::sleep(timeout) => {
            process_group.terminate();
            let _ = child.wait().await;
            let _ = stdout_task.await;
            let _ = stderr_task.await;
            return Err(EndpointApplicationError::known_failed_precondition(
                           "repository_command_timeout",
                           format!("repository command timed out after {}s", timeout.as_secs()),
                       ));
        }
        status = child.wait() => status.map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "repository_command_io_failed",
                format!("could not wait for repository command: {error}"),
            )
        })?,
    };
    process_group.terminate();
    let (stdout, stdout_truncated) = join_output(stdout_task).await?;
    let (stderr, stderr_truncated) = join_output(stderr_task).await?;
    let stdout = String::from_utf8_lossy(&stdout).into_owned();
    let stderr = String::from_utf8_lossy(&stderr).into_owned();
    let exit_code = status.code().unwrap_or(-1);
    Ok(ProcessResult {
        exit_code,
        stdout,
        stderr,
        stdout_truncated,
        stderr_truncated,
    })
}

async fn git_status(
    root: &Path,
    git: &GitRunner,
    canonical_remote_name: &str,
    cancellation: &CancellationToken,
) -> ApplicationResult<(Value, Option<Value>)> {
    let status = git.status(root, None, cancellation).await?;
    let remote_name = git
        .optional_text(
            root,
            [
                "config",
                "--get",
                &format!("branch.{}.remote", status.branch),
            ],
            cancellation,
        )
        .await?
        .unwrap_or_else(|| canonical_remote_name.to_owned());
    let remote = git
        .optional_text(root, ["remote", "get-url", &remote_name], cancellation)
        .await?;
    let metadata = json!({
        "branch": status.branch,
        "sha": status.head,
        "dirty": status.dirty,
        "changed_paths": status.changed_paths,
        "remote": remote,
        "remote_name": remote_name,
    });
    Ok((
        Value::String(serde_json::to_string(&metadata).expect("JSON value serializes")),
        Some(metadata),
    ))
}

fn working_directory(root: &Path, parameters: &Map<String, Value>) -> ApplicationResult<PathBuf> {
    let raw = optional_string(parameters, "_athena_workdir")?.unwrap_or(".");
    let root = root.canonicalize().map_err(file_error)?;
    let workdir = resolve_tool_path(&root, &root, raw, true)?;
    if workdir.is_dir() {
        Ok(workdir)
    } else {
        Err(EndpointApplicationError::known_invalid_argument(
            "invalid_workdir",
            "_athena_workdir must name an existing repository directory",
        ))
    }
}

pub(super) fn resolve_tool_path(
    root: &Path,
    base: &Path,
    raw_path: &str,
    must_exist: bool,
) -> ApplicationResult<PathBuf> {
    if raw_path.is_empty() || raw_path.contains('\0') {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "repository tool path must be non-empty and contain no NUL bytes",
        ));
    }
    let root = root.canonicalize().map_err(file_error)?;
    let base = base.canonicalize().map_err(file_error)?;
    let base_relative = base.strip_prefix(&root).map_err(|_| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_workdir",
            "repository tool workdir escaped the materialization",
        )
    })?;
    let raw = Path::new(raw_path);
    let components = if raw.is_absolute() {
        raw.strip_prefix(&root)
            .map_err(|_| {
                EndpointApplicationError::known_invalid_argument(
                    "invalid_path",
                    "absolute repository tool path escaped the materialization",
                )
            })?
            .components()
            .collect::<Vec<_>>()
    } else {
        base_relative
            .components()
            .chain(raw.components())
            .collect::<Vec<_>>()
    };
    let mut normalized = Vec::new();
    for component in components {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => normalized.push(part.to_os_string()),
            Component::ParentDir => {
                if normalized.pop().is_none() {
                    return Err(EndpointApplicationError::known_invalid_argument(
                        "invalid_path",
                        "repository tool path escaped the materialization",
                    ));
                }
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_path",
                    "repository tool path is invalid",
                ));
            }
        }
    }
    if normalized
        .first()
        .and_then(|part| part.to_str())
        .is_some_and(|part| matches!(part, ".git" | ".athena"))
    {
        return Err(EndpointApplicationError::known_permission_denied(
            "protected_path",
            "repository tools cannot access Git or endpoint control directories",
        ));
    }
    if normalized.is_empty() {
        return Ok(root);
    }
    let relative = normalized.into_iter().collect::<PathBuf>();
    resolve_workspace_path(&root, &relative.to_string_lossy(), must_exist)
}

fn repo_relative(root: &Path, path: &Path) -> ApplicationResult<String> {
    let root = root.canonicalize().map_err(file_error)?;
    let path = if path.exists() {
        path.canonicalize().map_err(file_error)?
    } else {
        path.to_path_buf()
    };
    let relative = path.strip_prefix(root).map_err(|_| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "repository tool path escaped the materialization",
        )
    })?;
    Ok(if relative.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        relative.to_string_lossy().into_owned()
    })
}

fn required_string<'a>(
    values: &'a Map<String, Value>,
    key: &str,
    allow_empty: bool,
) -> ApplicationResult<&'a str> {
    let value = values.get(key).and_then(Value::as_str).ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_parameters",
            format!("{key} must be a string"),
        )
    })?;
    if !allow_empty && value.trim().is_empty() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_parameters",
            format!("{key} must be non-empty"),
        ));
    }
    Ok(value)
}

fn optional_string<'a>(
    values: &'a Map<String, Value>,
    key: &str,
) -> ApplicationResult<Option<&'a str>> {
    match values.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_parameters",
            format!("{key} must be a string"),
        )),
    }
}

fn optional_u64(values: &Map<String, Value>, key: &str) -> ApplicationResult<Option<u64>> {
    match values.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(value)) => value.as_u64().map(Some).ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_repository_tool_parameters",
                format!("{key} must be a non-negative integer"),
            )
        }),
        Some(_) => Err(EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_parameters",
            format!("{key} must be a non-negative integer"),
        )),
    }
}

fn decode_document(encoded: Option<EncodedValue>, owner: &str) -> ApplicationResult<Value> {
    let encoded = encoded.ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_encoding",
            format!("{owner} is required"),
        )
    })?;
    if encoded.codec != REPOSITORY_TOOL_DOCUMENT_CODEC
        || encoded.media_type.as_deref() != Some(REPOSITORY_TOOL_DOCUMENT_MEDIA_TYPE)
        || encoded.schema_uri.is_some()
    {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_encoding",
            format!("{owner} must use the canonical repository-tool JSON codec"),
        ));
    }
    let Some(encoded_value::Body::InlineBytes(bytes)) = encoded.body else {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_encoding",
            format!("{owner} must use bounded inline bytes"),
        ));
    };
    if bytes.len() > MAX_DOCUMENT_BYTES {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "repository_tool_document_too_large",
            format!("{owner} exceeds {MAX_DOCUMENT_BYTES} bytes"),
        ));
    }
    serde_json::from_slice(&bytes).map_err(|error| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_repository_tool_parameters",
            format!("{owner} is not valid JSON: {error}"),
        )
    })
}

fn encode_document(value: &Value) -> ApplicationResult<EncodedValue> {
    let bytes = serde_json::to_vec(value).map_err(|error| {
        EndpointApplicationError::known_unavailable(
            "repository_tool_internal",
            format!("could not encode repository tool result: {error}"),
        )
    })?;
    if bytes.len() > MAX_DOCUMENT_BYTES {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "repository_tool_document_too_large",
            format!("repository tool result exceeds {MAX_DOCUMENT_BYTES} bytes"),
        ));
    }
    Ok(EncodedValue {
        codec: REPOSITORY_TOOL_DOCUMENT_CODEC.to_owned(),
        body: Some(encoded_value::Body::InlineBytes(bytes)),
        media_type: Some(REPOSITORY_TOOL_DOCUMENT_MEDIA_TYPE.to_owned()),
        schema_uri: None,
    })
}

async fn read_bounded_output<R>(mut reader: R) -> io::Result<(Vec<u8>, bool)>
where
    R: AsyncRead + Unpin,
{
    let mut output = Vec::new();
    let mut truncated = false;
    let mut buffer = [0_u8; 16 * 1024];
    loop {
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        let remaining = MAX_COMMAND_OUTPUT_BYTES.saturating_sub(output.len());
        if remaining > 0 {
            output.extend_from_slice(&buffer[..read.min(remaining)]);
        }
        truncated |= read > remaining;
    }
    Ok((output, truncated))
}

async fn join_output(
    task: tokio::task::JoinHandle<io::Result<(Vec<u8>, bool)>>,
) -> ApplicationResult<(Vec<u8>, bool)> {
    task.await
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "repository_command_io_failed",
                format!("repository command output task failed: {error}"),
            )
        })?
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "repository_command_io_failed",
                format!("could not read repository command output: {error}"),
            )
        })
}

fn encode_hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(DIGITS[(byte >> 4) as usize] as char);
        encoded.push(DIGITS[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn decode_hex(value: &str) -> Option<Vec<u8>> {
    if value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let high = (pair[0] as char).to_digit(16)?;
            let low = (pair[1] as char).to_digit(16)?;
            Some(((high << 4) | low) as u8)
        })
        .collect()
}

fn file_error(error: io::Error) -> crate::endpoint_runtime::EndpointApplicationError {
    EndpointApplicationError::known_unavailable("repository_tool_io_failed", error.to_string())
}

struct ProcessGroupGuard {
    process_group_id: Option<i32>,
}

impl ProcessGroupGuard {
    fn new(process_group_id: i32) -> Self {
        Self {
            process_group_id: Some(process_group_id),
        }
    }

    fn terminate(&mut self) {
        if let Some(process_group_id) = self.process_group_id.take() {
            let _ = killpg(Pid::from_raw(process_group_id), Signal::SIGKILL);
        }
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.terminate();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repository_document_codec_is_exact() {
        let value = json!({"path": "src/lib.rs"});
        let encoded = encode_document(&value).unwrap();
        assert_eq!(decode_document(Some(encoded), "parameters").unwrap(), value);
    }

    #[test]
    fn tool_paths_cannot_escape_or_enter_control_directories() {
        let root = tempfile::tempdir().unwrap();
        assert!(resolve_tool_path(root.path(), root.path(), "../outside", false).is_err());
        assert!(resolve_tool_path(root.path(), root.path(), ".git/config", false).is_err());
        assert!(resolve_tool_path(root.path(), root.path(), ".athena/state", false).is_err());
    }

    #[tokio::test]
    async fn command_metadata_survives_the_child_removing_its_materialization() {
        let temporary = tempfile::tempdir().expect("create temporary directory");
        let root = temporary.path().join("workspace");
        fs::create_dir(&root).expect("create workspace");
        let parameters = Map::from_iter([
            (
                "command".to_owned(),
                json!([
                    "/bin/sh",
                    "-c",
                    "target=$PWD; cd /; mv \"$target\" \"$target-moved\""
                ]),
            ),
            ("workdir".to_owned(), Value::String(".".to_owned())),
        ]);

        let (_, metadata) = run_command(&root, &root, &parameters, &CancellationToken::new())
            .await
            .expect("post-execution metadata uses pre-spawn geometry");
        assert!(!root.exists());
        assert!(temporary.path().join("workspace-moved").exists());
        assert_eq!(metadata.expect("command metadata")["workdir"], ".");
    }
}
