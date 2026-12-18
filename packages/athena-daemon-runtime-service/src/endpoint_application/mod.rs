//! Typed workspace and authoring-context command application.
//!
//! Logical identity remains in the server-issued workspace, authoring-context,
//! and binding IDs. Paths are validated endpoint-local bindings and no command
//! changes a materialization's selected branch.

mod adoption;
pub(crate) mod exact_revision;
mod execution_worktree;
mod files;
mod git;
mod image_builds;
mod image_context;
mod process_sessions;
mod publication_commands;
pub(crate) mod python_repl;
mod repository_tools;
mod scanner_environments;

use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    path::{Component, Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex as StdMutex, RwLock,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use athena_core_control::{FailureCertainty, FailureKind};
use athena_proto::{
    discovery::v1::DiscoverySnapshot as ProtoDiscoverySnapshot,
    runtime::endpoint::v1::{
        command_result, endpoint_command, AuthoringContextObservation, ConfigDocumentResult,
        ConfigListResult, DiscoveryResult, EmptyCommandResult, EndpointCommand,
        GetRemoteHeadCommand, GitCommitResult, GitPushResult, GitStatusResult,
        InspectorCatalogResult, MaterializationFence, MaterializationReconcileMode,
        MaterializationReconciledResult, MaterializationResult, ObservationConfidence,
        RemoteBranch, RemoteBranchesResult, RemoteHeadResult, RepositoryObservation,
        RepositoryToolResult, WorkspaceFileResult, WorkspaceFileSearchResult,
        WorkspaceFileWrittenResult, WorkspaceRegistryEntry, WorkspaceRegistryResult,
    },
};
use prost::Message;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    control_client::{ControlClient, ControlClientError},
    discovery::{
        load_discovery_config, DiscoveryCoordinator, ScannerRunErrorCode, SupportedLanguageRegistry,
    },
    endpoint_runtime::{EndpointApplicationError, EndpointRuntimeSnapshot},
    inspector::{InspectorBuilder, InspectorService},
    workspace::EnrolledWorkspace,
};

use files::{
    encode_config_document, list_configs, read_config, read_workspace_file, resolve_workspace_path,
    search_workspace_files, write_workspace_file,
};
use git::{git_detail, validate_commit_id, GitRunner, GitStatus};

pub use athena_proto::codecs::{
    JSON_MEDIA_TYPE as REPOSITORY_TOOL_DOCUMENT_MEDIA_TYPE,
    REPOSITORY_TOOL_DOCUMENT as REPOSITORY_TOOL_DOCUMENT_CODEC,
};
pub(crate) use execution_worktree::ExecutionWorktree;
pub use files::{CONFIG_DOCUMENT_CODEC, CONFIG_DOCUMENT_MEDIA_TYPE};

const DRAIN_CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);
const DISCOVERY_SNAPSHOT_MAX_BYTES: usize = 64 * 1024 * 1024;
const SCANNER_FAILURE_STDERR_TAIL_CHARS: usize = 1024;

pub type ApplicationResult<T> = Result<T, EndpointApplicationError>;

pub(crate) async fn verify_remote_fetch_access(
    root: &Path,
    remote: &str,
    repository_identity: &str,
    cancellation: &CancellationToken,
) -> ApplicationResult<()> {
    GitRunner::default()
        .verify_remote_fetch_access(root, remote, repository_identity, cancellation)
        .await
}

#[derive(Debug, Clone)]
pub struct EndpointWorkspaceRegistration {
    pub workspace_id: String,
    pub local_path: PathBuf,
    pub repo_url: Option<String>,
    pub canonical_remote_name: String,
}

impl From<&EnrolledWorkspace> for EndpointWorkspaceRegistration {
    fn from(workspace: &EnrolledWorkspace) -> Self {
        Self {
            workspace_id: workspace.workspace_id.to_string(),
            local_path: workspace.root.clone(),
            repo_url: Some(workspace.repo_url.clone()),
            canonical_remote_name: workspace.canonical_remote_name.clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct WorkspaceRecord {
    workspace_id: String,
    local_path: PathBuf,
    git_dir: PathBuf,
    repo_url: Option<String>,
    canonical_remote_name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MaterializationKind {
    RepositoryRoot,
    ManagedWorktree,
}

#[derive(Debug, Clone)]
struct LocalMaterialization {
    fence: MaterializationFence,
    path: PathBuf,
    kind: MaterializationKind,
}

struct InspectorRuntime {
    materialization: LocalMaterialization,
    builder: Arc<StdMutex<InspectorBuilder>>,
    service: Arc<InspectorService>,
}

pub struct EndpointCommandHandler {
    supervisor: crate::lifecycle::ResourceSupervisor,
    control_client: ControlClient,
    workspaces: BTreeMap<String, WorkspaceRecord>,
    workspace_locks: BTreeMap<String, Arc<Mutex<()>>>,
    materializations: RwLock<BTreeMap<String, LocalMaterialization>>,
    active_commands: Arc<StdMutex<BTreeMap<String, CancellationToken>>>,
    process_sessions: process_sessions::ProcessSessionManager,
    python_repl: python_repl::PythonReplSupervisor,
    draining: AtomicBool,
    shutdown: CancellationToken,
    git: GitRunner,
    inspectors: Mutex<BTreeMap<String, InspectorRuntime>>,
}

impl std::fmt::Debug for EndpointCommandHandler {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("EndpointCommandHandler")
    }
}

mod repository_commands;
mod workspace_commands;

fn resolve_workspace_git_dir(workspace_path: &Path) -> ApplicationResult<PathBuf> {
    let output = std::process::Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null"])
        .arg("-C")
        .arg(workspace_path)
        .args(["rev-parse", "--absolute-git-dir"])
        .env_clear()
        .envs(crate::process_environment::git_process_environment())
        .stdin(std::process::Stdio::null())
        .output()
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "workspace_git_invalid",
                format!("could not inspect workspace Git directory: {error}"),
            )
        })?;
    if !output.status.success() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "workspace_git_invalid",
            String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        ));
    }
    let raw = std::str::from_utf8(&output.stdout)
        .map_err(|error| {
            EndpointApplicationError::known_failed_precondition(
                "workspace_git_invalid",
                format!("Git directory path is not UTF-8: {error}"),
            )
        })?
        .trim();
    if raw.is_empty() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "workspace_git_invalid",
            "Git returned no workspace Git directory",
        ));
    }
    let git_dir = PathBuf::from(raw).canonicalize().map_err(file_error)?;
    if !git_dir.is_dir() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "workspace_git_invalid",
            "workspace Git directory is not a directory",
        ));
    }
    Ok(git_dir)
}

fn managed_materialization_path(
    workspace: &WorkspaceRecord,
    binding_id: &str,
) -> ApplicationResult<PathBuf> {
    let path = workspace
        .local_path
        .join(".athena/runtime/authoring-contexts")
        .join(binding_id);
    lexical_absolute(&path)
}

struct ActiveCommandGuard {
    command_id: String,
    active: Arc<StdMutex<BTreeMap<String, CancellationToken>>>,
}

impl Drop for ActiveCommandGuard {
    fn drop(&mut self) {
        self.active
            .lock()
            .expect("active command lock poisoned")
            .remove(&self.command_id);
    }
}

fn redact_discovery_issue_paths(
    issue: &mut athena_proto::discovery::v1::DiscoveryIssue,
    endpoint_roots: &[&Path],
) {
    let roots = endpoint_root_strings(endpoint_roots);
    for root in roots {
        issue.message = issue.message.replace(&root, "<workspace>");
        for value in [
            &mut issue.hint,
            &mut issue.interpreter,
            &mut issue.file,
            &mut issue.traceback,
        ]
        .into_iter()
        .flatten()
        {
            *value = value.replace(&root, "<workspace>");
        }
    }
}

fn endpoint_root_strings(endpoint_roots: &[&Path]) -> Vec<String> {
    let mut roots = endpoint_roots
        .iter()
        .map(|path| path.to_string_lossy().into_owned())
        .filter(|path| !path.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    roots.sort_by_key(|path| std::cmp::Reverse(path.len()));
    roots
}

fn completed() -> command_result::Outcome {
    command_result::Outcome::Completed(EmptyCommandResult {})
}

fn require_fence(fence: Option<MaterializationFence>) -> ApplicationResult<MaterializationFence> {
    let fence = fence.ok_or_else(|| {
        EndpointApplicationError::known_failed_precondition(
            "invalid_materialization",
            "command omitted its materialization fence",
        )
    })?;
    for (field, value) in [
        ("workspace_id", &fence.workspace_id),
        ("authoring_context_id", &fence.authoring_context_id),
        (
            "context_materialization_binding_id",
            &fence.context_materialization_binding_id,
        ),
        ("branch_name", &fence.branch_name),
    ] {
        if value.is_empty() || value.trim() != value {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_materialization",
                format!("materialization {field} must be non-empty and trimmed"),
            ));
        }
    }
    for (field, value) in [
        ("workspace_id", &fence.workspace_id),
        ("authoring_context_id", &fence.authoring_context_id),
        (
            "context_materialization_binding_id",
            &fence.context_materialization_binding_id,
        ),
    ] {
        if !is_canonical_uuid(value) {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_materialization",
                format!("materialization {field} must be one UUID"),
            ));
        }
    }
    Ok(fence)
}

fn is_canonical_uuid(value: &str) -> bool {
    Uuid::parse_str(value)
        .map(|id| id.to_string() == value)
        .unwrap_or(false)
}

async fn materialization_result(
    materialization: &LocalMaterialization,
    git: &GitRunner,
    cancellation: &CancellationToken,
) -> ApplicationResult<MaterializationResult> {
    let status = git
        .status(
            &materialization.path,
            Some(&materialization.fence.branch_name),
            cancellation,
        )
        .await?;
    Ok(materialization_result_from_status(materialization, status))
}

fn materialization_result_from_status(
    materialization: &LocalMaterialization,
    status: GitStatus,
) -> MaterializationResult {
    MaterializationResult {
        materialization: Some(materialization.fence.clone()),
        materialized_path: materialization.path.display().to_string(),
        head_sha: status.head,
        is_dirty: status.dirty,
    }
}

fn require_clean_exact_status(status: &GitStatus, commit_sha: &str) -> ApplicationResult<()> {
    if status.dirty {
        return Err(EndpointApplicationError::known_failed_precondition(
            "target_dirty",
            "materialization contains uncommitted changes",
        ));
    }
    if status.head.as_deref() != Some(commit_sha) {
        return Err(EndpointApplicationError::known_conflict(
            "existing_worktree_conflict",
            format!(
                "materialization HEAD is {}, requested {commit_sha}",
                status.head.as_deref().unwrap_or("<unborn>")
            ),
        ));
    }
    Ok(())
}

fn git_status_result(status: GitStatus) -> GitStatusResult {
    GitStatusResult {
        branch_name: status.branch,
        head_sha: status.head,
        is_dirty: status.dirty,
        changed_paths: status.changed_paths,
    }
}

fn parse_remote_branches(output: &str) -> Vec<RemoteBranch> {
    let mut branches = output
        .lines()
        .filter_map(|line| {
            let (head_sha, reference) = line.trim().split_once('\t')?;
            let branch_name = crate::git_refs::branch_name(reference)?;
            if head_sha.is_empty() {
                return None;
            }
            Some(RemoteBranch {
                branch_name: branch_name.to_owned(),
                head_sha: head_sha.to_owned(),
            })
        })
        .collect::<Vec<_>>();
    branches.sort_by(|left, right| left.branch_name.cmp(&right.branch_name));
    branches
}

fn remote_identities(root: &Path, raw: &[u8]) -> ApplicationResult<Vec<String>> {
    let identities = remote_urls(root, raw)?
        .iter()
        .map(|value| athena_core_control::normalize_repo_identity(value))
        .filter(|value| !value.is_empty())
        .collect::<BTreeSet<_>>();
    Ok(identities.into_iter().collect())
}

/// Resolve local transports relative to the checkout that owns the Git config,
/// so the same URL can be used from an independent execution repository.
fn remote_urls(root: &Path, raw: &[u8]) -> ApplicationResult<Vec<String>> {
    let text = std::str::from_utf8(raw).map_err(|error| {
        EndpointApplicationError::known_internal(
            "git_invalid_output",
            format!("Git remote URL output is not UTF-8: {error}"),
        )
    })?;
    Ok(text
        .lines()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            let contextual = !Path::new(value).is_absolute()
                && !value.contains("://")
                && !looks_like_scp_remote(value);
            if contextual {
                root.join(value).to_string_lossy().into_owned()
            } else {
                value.to_owned()
            }
        })
        .collect())
}

fn looks_like_scp_remote(value: &str) -> bool {
    let Some((host, path)) = value.split_once(':') else {
        return false;
    };
    !host.is_empty() && !host.contains('/') && !path.is_empty() && !path.starts_with('\\')
}

fn discovery_error(
    error: crate::discovery::DiscoveryScanError,
    endpoint_roots: &[&Path],
) -> EndpointApplicationError {
    let message = discovery_error_message(&error, endpoint_roots);
    let (kind, code, retryable) = match &error {
        crate::discovery::DiscoveryScanError::Scanner(scanner) => (
            if matches!(
                scanner.code,
                ScannerRunErrorCode::StartupTimeout
                    | ScannerRunErrorCode::ScanTimeout
                    | ScannerRunErrorCode::Io
            ) {
                FailureKind::Unavailable
            } else {
                FailureKind::FailedPrecondition
            },
            match scanner.code {
                ScannerRunErrorCode::ScanTimeout => "scanner_scan_timeout",
                ScannerRunErrorCode::StartupTimeout => "scanner_startup_timeout",
                ScannerRunErrorCode::Cancelled => "cancelled",
                ScannerRunErrorCode::InterpreterNotFound => "scanner_interpreter_missing",
                ScannerRunErrorCode::ProtocolMismatch => "scanner_protocol_mismatch",
                ScannerRunErrorCode::InvalidOutput => "scanner_invalid_output",
                _ => "scanner_failed",
            },
            matches!(
                scanner.code,
                ScannerRunErrorCode::StartupTimeout
                    | ScannerRunErrorCode::ScanTimeout
                    | ScannerRunErrorCode::Io
            ),
        ),
        crate::discovery::DiscoveryScanError::Config(_) => (
            FailureKind::FailedPrecondition,
            "discovery_config_invalid",
            false,
        ),
        crate::discovery::DiscoveryScanError::Candidates(_) => (
            FailureKind::Unavailable,
            "discovery_candidates_failed",
            true,
        ),
    };
    EndpointApplicationError::known(kind, code, message, retryable)
}

fn discovery_error_message(
    error: &crate::discovery::DiscoveryScanError,
    endpoint_roots: &[&Path],
) -> String {
    let mut message = error.to_string();
    let crate::discovery::DiscoveryScanError::Scanner(scanner) = error else {
        return message;
    };
    if let Some(interpreter) = scanner
        .interpreter
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        message.push_str(&format!(" (interpreter: {interpreter})"));
    }
    let stderr = scanner.stderr_tail.trim();
    if !stderr.is_empty() {
        let start = stderr
            .char_indices()
            .rev()
            .nth(SCANNER_FAILURE_STDERR_TAIL_CHARS - 1)
            .map_or(0, |(index, _)| index);
        message.push_str("\nstderr tail:\n");
        message.push_str(&stderr[start..]);
    }
    for root in endpoint_root_strings(endpoint_roots) {
        message = message.replace(&root, "<workspace>");
    }
    message
}

fn ensure_internal_parent(workspace_root: &Path, target: &Path) -> ApplicationResult<()> {
    let parent = target.parent().ok_or_else(|| {
        EndpointApplicationError::known_failed_precondition(
            "invalid_worktree_path",
            "worktree has no parent",
        )
    })?;
    let relative = parent.strip_prefix(workspace_root).map_err(|_| {
        EndpointApplicationError::known_failed_precondition(
            "invalid_worktree_path",
            "managed worktree escaped workspace root",
        )
    })?;
    let mut current = workspace_root.to_path_buf();
    for component in relative.components() {
        let Component::Normal(part) = component else {
            continue;
        };
        current.push(part);
        match std::fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "invalid_worktree_path",
                    format!("unsafe worktree parent: {}", current.display()),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                std::fs::create_dir(&current).map_err(file_error)?;
            }
            Err(error) => return Err(file_error(error)),
        }
    }
    Ok(())
}

fn lexical_absolute(path: &Path) -> ApplicationResult<PathBuf> {
    if !path.is_absolute() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "invalid_worktree_path",
            "requested materialization path must be absolute",
        ));
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => normalized.push(prefix.as_os_str()),
            Component::RootDir => normalized.push(component.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                if !normalized.pop() {
                    return Err(EndpointApplicationError::known_failed_precondition(
                        "invalid_worktree_path",
                        "requested materialization path escapes its root",
                    ));
                }
            }
            Component::Normal(part) => normalized.push(part),
        }
    }
    Ok(normalized)
}

fn reject_symlink(path: &Path) -> ApplicationResult<()> {
    if std::fs::symlink_metadata(path)
        .map_err(file_error)?
        .file_type()
        .is_symlink()
    {
        Err(EndpointApplicationError::known_failed_precondition(
            "invalid_worktree",
            "materialization path must not be a symlink",
        ))
    } else {
        Ok(())
    }
}

fn stale_fence_error() -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "stale_materialization",
        "materialization fence does not match the registered binding",
    )
}

fn file_error(error: std::io::Error) -> EndpointApplicationError {
    EndpointApplicationError::known_unavailable("endpoint_io_failed", error.to_string())
}

fn materialization_outcome_ambiguous(error: EndpointApplicationError) -> EndpointApplicationError {
    if error.certainty == FailureCertainty::Unknown {
        return error;
    }
    EndpointApplicationError::outcome_unknown(
        FailureKind::Unavailable,
        athena_proto::transport::COMMAND_OUTCOME_AMBIGUOUS_CODE,
        format!("materialization outcome requires exact-status recovery: {error}"),
        true,
    )
}

fn unix_time_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
