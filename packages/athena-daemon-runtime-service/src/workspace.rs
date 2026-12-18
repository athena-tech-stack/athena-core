//! Rust-owned workspace bootstrap and observation.
//!
//! Workspace paths are physical bindings only.  The server-issued workspace
//! id and authoring context remain the logical identities, and observing a
//! repository never checks out or rewrites a branch.

use std::{
    collections::{HashMap, HashSet},
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::process::Command;
use uuid::Uuid;

use crate::control_client::{EnrollmentResponse, RepositoryDeclaration};

const GIT_TIMEOUT: Duration = Duration::from_secs(30);
const GIT_OUTPUT_LIMIT: usize = 4 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum WorkspaceError {
    #[error("workspace I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("workspace metadata I/O failed during {operation} at '{path}': {source}")]
    MetadataIo {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("workspace Git operation failed: {0}")]
    Git(String),
    #[error("workspace metadata is invalid: {0}")]
    Metadata(#[from] serde_json::Error),
    #[error("workspace contract failed: {0}")]
    Contract(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RepositoryObservation {
    pub root: PathBuf,
    pub git_remote: String,
    pub canonical_remote_name: String,
    pub name: String,
    pub last_commit_sha: Option<String>,
    pub current_branch: Option<String>,
    pub is_dirty: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnrolledWorkspace {
    pub workspace_id: Uuid,
    pub workspace_name: String,
    pub repo_url: String,
    pub root: PathBuf,
    pub canonical_remote_name: String,
    pub last_commit_sha: Option<String>,
    pub current_branch: Option<String>,
    pub is_dirty: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WorkspaceMetadata {
    version: u32,
    server_url: String,
    compute_endpoint_id: Uuid,
    workspace_id: Uuid,
    workspace_name: String,
    repo_url: String,
    canonical_remote_name: String,
}

impl RepositoryObservation {
    pub fn enrollment_declaration(&self) -> RepositoryDeclaration {
        RepositoryDeclaration {
            git_remote: self.git_remote.clone(),
            canonical_remote_name: self.canonical_remote_name.clone(),
            name: self.name.clone(),
            local_path: self.root.display().to_string(),
            last_commit_sha: self.last_commit_sha.clone(),
            current_branch: self.current_branch.clone(),
            is_dirty: self.is_dirty,
        }
    }
}

pub async fn inspect_repositories(
    paths: &[PathBuf],
) -> Result<Vec<RepositoryObservation>, WorkspaceError> {
    if paths.is_empty() {
        return Err(WorkspaceError::Contract(
            "sync requires at least one workspace path".to_owned(),
        ));
    }
    let mut observations = Vec::with_capacity(paths.len());
    let mut seen = HashSet::with_capacity(paths.len());
    for path in paths {
        let observation = inspect_repository(path).await?;
        if seen.insert(observation.root.clone()) {
            observations.push(observation);
        }
    }
    require_unique_repository_identities(&observations)?;
    Ok(observations)
}

fn require_unique_repository_identities(
    repositories: &[RepositoryObservation],
) -> Result<(), WorkspaceError> {
    let mut roots_by_repo_id = HashMap::with_capacity(repositories.len());
    for repository in repositories {
        let repo_id = athena_core_control::normalize_repo_identity(&repository.git_remote);
        if let Some(first_root) = roots_by_repo_id.insert(repo_id.clone(), &repository.root) {
            return Err(WorkspaceError::Contract(format!(
                "workspace roots {} and {} resolve to the same canonical Git repository {repo_id:?}; sync each repository only once",
                first_root.display(),
                repository.root.display(),
            )));
        }
    }
    Ok(())
}

pub async fn inspect_repository(path: &Path) -> Result<RepositoryObservation, WorkspaceError> {
    let root = path.canonicalize()?;
    if !root.is_dir() {
        return Err(WorkspaceError::Contract(format!(
            "workspace is not a directory: {}",
            root.display()
        )));
    }
    let top_level = git_text(&root, ["rev-parse", "--show-toplevel"]).await?;
    let top_level = PathBuf::from(top_level).canonicalize()?;
    if top_level != root {
        return Err(WorkspaceError::Contract(format!(
            "workspace path must be the Git repository root: {}",
            root.display()
        )));
    }

    let remotes = git_lines(&root, ["remote"]).await?;
    if remotes.is_empty() {
        return Err(WorkspaceError::Contract(format!(
            "workspace has no Git remote: {}",
            root.display()
        )));
    }
    let canonical_remote_name = if remotes.iter().any(|remote| remote == "origin") {
        "origin".to_owned()
    } else {
        remotes[0].clone()
    };
    let git_remote = git_text(
        &root,
        [
            OsStr::new("remote"),
            OsStr::new("get-url"),
            OsStr::new(&canonical_remote_name),
        ],
    )
    .await?;
    if git_remote.trim().is_empty() {
        return Err(WorkspaceError::Contract(
            "canonical Git remote URL is empty".to_owned(),
        ));
    }
    let current_branch = git_optional_text(&root, ["symbolic-ref", "HEAD"])
        .await?
        .map(|reference| {
            crate::git_refs::branch_name(&reference)
                .map(str::to_owned)
                .ok_or_else(|| WorkspaceError::Contract("HEAD must refer to a branch".to_owned()))
        })
        .transpose()?;
    let last_commit_sha = git_optional_text(&root, ["rev-parse", "HEAD"]).await?;
    let status = git_bytes(&root, ["status", "--porcelain=v1", "-z"]).await?;
    let name = root
        .file_name()
        .and_then(OsStr::to_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("workspace")
        .to_owned();

    Ok(RepositoryObservation {
        root,
        git_remote: git_remote.trim().to_owned(),
        canonical_remote_name,
        name,
        last_commit_sha,
        current_branch,
        is_dirty: !status.is_empty(),
    })
}

pub fn bind_enrollment(
    server_url: &str,
    compute_endpoint_id: Uuid,
    observed: &[RepositoryObservation],
    enrollment: &EnrollmentResponse,
) -> Result<Vec<EnrolledWorkspace>, WorkspaceError> {
    if enrollment.endpoint.id != compute_endpoint_id {
        return Err(WorkspaceError::Contract(
            "workspace binding endpoint identity changed".to_owned(),
        ));
    }
    if observed.len() != enrollment.repositories.len() {
        return Err(WorkspaceError::Contract(
            "enrollment changed the repository binding count".to_owned(),
        ));
    }
    let mut remaining = enrollment.repositories.clone();
    let mut bound = Vec::with_capacity(observed.len());
    for repository in observed {
        let local_path = repository.root.display().to_string();
        let position = remaining
            .iter()
            .position(|binding| {
                Path::new(&binding.local_path)
                    .canonicalize()
                    .is_ok_and(|path| path == repository.root)
            })
            .ok_or_else(|| {
                WorkspaceError::Contract(format!(
                    "enrollment omitted repository binding for {local_path}"
                ))
            })?;
        let binding = remaining.remove(position);
        let workspace = EnrolledWorkspace {
            workspace_id: binding.workspace_id,
            workspace_name: binding.workspace_name,
            repo_url: binding.repo_url,
            root: repository.root.clone(),
            canonical_remote_name: repository.canonical_remote_name.clone(),
            last_commit_sha: repository.last_commit_sha.clone(),
            current_branch: repository.current_branch.clone(),
            is_dirty: repository.is_dirty,
        };
        persist_workspace_metadata(server_url, compute_endpoint_id, &workspace)?;
        bound.push(workspace);
    }
    Ok(bound)
}

fn persist_workspace_metadata(
    server_url: &str,
    compute_endpoint_id: Uuid,
    workspace: &EnrolledWorkspace,
) -> Result<(), WorkspaceError> {
    let athena_dir = workspace.root.join(".athena");
    fs::create_dir_all(&athena_dir)?;
    fs::set_permissions(&athena_dir, fs::Permissions::from_mode(0o700))?;
    let document = WorkspaceMetadata {
        version: 1,
        server_url: server_url.to_owned(),
        compute_endpoint_id,
        workspace_id: workspace.workspace_id,
        workspace_name: workspace.workspace_name.clone(),
        repo_url: workspace.repo_url.clone(),
        canonical_remote_name: workspace.canonical_remote_name.clone(),
    };
    atomic_json_write(&athena_dir.join("workspace.json"), &document)?;
    Ok(())
}

pub fn read_workspace_server(path: &Path) -> Result<Option<String>, WorkspaceError> {
    let metadata_path = path.join(".athena/workspace.json");
    match fs::read(metadata_path) {
        Ok(bytes) => {
            let document: WorkspaceMetadata = serde_json::from_slice(&bytes)?;
            if document.version != 1 {
                return Err(WorkspaceError::Contract(
                    "workspace metadata version is unsupported".to_owned(),
                ));
            }
            Ok(Some(document.server_url))
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn atomic_json_write(path: &Path, value: &impl Serialize) -> Result<(), WorkspaceError> {
    let parent = path
        .parent()
        .ok_or_else(|| WorkspaceError::Contract("metadata path has no parent".to_owned()))?;
    let temporary = parent.join(format!(".workspace.{}.tmp", Uuid::new_v4().simple()));
    let bytes = serde_json::to_vec_pretty(value)?;
    let context = |operation, path: &Path| {
        let path = path.to_path_buf();
        move |source| WorkspaceError::MetadataIo {
            operation,
            path,
            source,
        }
    };
    let result = (|| -> Result<(), WorkspaceError> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)
            .map_err(context("create temporary file", &temporary))?;
        file.write_all(&bytes)
            .map_err(context("write temporary file", &temporary))?;
        file.write_all(b"\n")
            .map_err(context("write temporary file", &temporary))?;
        file.sync_all()
            .map_err(context("sync temporary file", &temporary))?;
        fs::rename(&temporary, path).map_err(context("rename temporary file", path))?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
            .map_err(context("set permissions", path))?;
        File::open(parent)
            .map_err(context("open parent directory", parent))?
            .sync_all()
            .map_err(context("sync parent directory", parent))
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result?;
    Ok(())
}

async fn git_text<I, S>(root: &Path, arguments: I) -> Result<String, WorkspaceError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let bytes = git_bytes(root, arguments).await?;
    let value = String::from_utf8(bytes)
        .map_err(|error| WorkspaceError::Git(format!("Git returned non-UTF-8 output: {error}")))?;
    Ok(value.trim().to_owned())
}

async fn git_optional_text<I, S>(
    root: &Path,
    arguments: I,
) -> Result<Option<String>, WorkspaceError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let arguments = arguments
        .into_iter()
        .map(|argument| argument.as_ref().to_os_string())
        .collect::<Vec<OsString>>();
    match run_git(root, &arguments).await? {
        GitOutput {
            success: true,
            stdout,
            ..
        } => {
            let value = String::from_utf8(stdout).map_err(|error| {
                WorkspaceError::Git(format!("Git returned non-UTF-8 output: {error}"))
            })?;
            Ok(Some(value.trim().to_owned()).filter(|value| !value.is_empty()))
        }
        GitOutput { success: false, .. } => Ok(None),
    }
}

async fn git_lines<I, S>(root: &Path, arguments: I) -> Result<Vec<String>, WorkspaceError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    Ok(git_text(root, arguments)
        .await?
        .lines()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
        .collect())
}

async fn git_bytes<I, S>(root: &Path, arguments: I) -> Result<Vec<u8>, WorkspaceError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<OsStr>,
{
    let arguments = arguments
        .into_iter()
        .map(|argument| argument.as_ref().to_os_string())
        .collect::<Vec<OsString>>();
    let output = run_git(root, &arguments).await?;
    if !output.success {
        return Err(WorkspaceError::Git(output.detail));
    }
    Ok(output.stdout)
}

struct GitOutput {
    success: bool,
    stdout: Vec<u8>,
    detail: String,
}

async fn run_git(root: &Path, arguments: &[OsString]) -> Result<GitOutput, WorkspaceError> {
    let child = Command::new("git")
        .args(["-c", "core.hooksPath=/dev/null"])
        .arg("-C")
        .arg(root)
        .args(arguments)
        .env_clear()
        .envs(crate::process_environment::git_process_environment())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| WorkspaceError::Git(format!("could not start Git: {error}")))?;
    let output = tokio::time::timeout(GIT_TIMEOUT, child.wait_with_output())
        .await
        .map_err(|_| WorkspaceError::Git("Git command timed out".to_owned()))??;
    if output.stdout.len() > GIT_OUTPUT_LIMIT || output.stderr.len() > GIT_OUTPUT_LIMIT {
        return Err(WorkspaceError::Git(
            "Git command output exceeded its limit".to_owned(),
        ));
    }
    let detail = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    Ok(GitOutput {
        success: output.status.success(),
        stdout: output.stdout,
        detail: if detail.is_empty() {
            format!("Git exited with {}", output.status)
        } else {
            detail
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_write_reports_operation_path_and_original_io_error() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("missing/workspace.json");
        let error = atomic_json_write(&path, &serde_json::json!({})).unwrap_err();
        assert!(error.to_string().contains("create temporary file"));
        assert!(error.to_string().contains("missing/.workspace."));
        let WorkspaceError::MetadataIo { source, .. } = error else {
            panic!("expected I/O context")
        };
        assert_eq!(source.kind(), io::ErrorKind::NotFound);
        assert!(source.raw_os_error().is_some());

        let target = root.path().join("workspace.json");
        fs::create_dir(&target).unwrap();
        let error = atomic_json_write(&target, &serde_json::json!({})).unwrap_err();
        assert!(error.to_string().contains("rename temporary file"));
        assert!(error.to_string().contains(target.to_str().unwrap()));
        assert!(
            target.is_dir(),
            "failed writes preserve the existing destination"
        );
        assert_eq!(
            fs::read_dir(root.path()).unwrap().count(),
            1,
            "temporary file cleaned up"
        );
    }

    #[test]
    fn metadata_write_replaces_json_with_private_permissions() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("workspace.json");
        for value in [
            serde_json::json!({"version": 1}),
            serde_json::json!({"version": 2}),
        ] {
            atomic_json_write(&path, &value).unwrap();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&fs::read(&path).unwrap()).unwrap(),
                value
            );
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        assert_eq!(fs::read_dir(root.path()).unwrap().count(), 1);
    }

    fn repository_observation(root: &str, git_remote: &str) -> RepositoryObservation {
        RepositoryObservation {
            root: PathBuf::from(root),
            git_remote: git_remote.to_owned(),
            canonical_remote_name: "origin".to_owned(),
            name: "fixture".to_owned(),
            last_commit_sha: None,
            current_branch: Some("main".to_owned()),
            is_dirty: false,
        }
    }

    #[test]
    fn canonical_repository_duplicates_are_rejected_before_enrollment() {
        let repositories = [
            repository_observation("/work/first", "https://github.com/athenalabs/fixture.git"),
            repository_observation("/work/second", "git@github.com:athenalabs/fixture.git"),
        ];

        let error = require_unique_repository_identities(&repositories)
            .expect_err("canonical duplicate repositories");
        assert!(error.to_string().contains("/work/first"));
        assert!(error.to_string().contains("/work/second"));
        assert!(error.to_string().contains("github.com/athenalabs/fixture"));
    }

    #[tokio::test]
    async fn observation_does_not_change_the_selected_branch() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let remote = directory.path().join("remote.git");
        let workspace = directory.path().join("workspace");
        assert!(Command::new("git")
            .args(["init", "--bare"])
            .arg(&remote)
            .status()
            .await
            .expect("git")
            .success());
        assert!(Command::new("git")
            .args(["init", "-b", "chosen"])
            .arg(&workspace)
            .status()
            .await
            .expect("git")
            .success());
        assert!(Command::new("git")
            .arg("-C")
            .arg(&workspace)
            .args(["remote", "add", "origin"])
            .arg(&remote)
            .status()
            .await
            .expect("git")
            .success());

        let observed = inspect_repository(&workspace).await.expect("observation");
        assert_eq!(observed.current_branch.as_deref(), Some("chosen"));
        assert_eq!(
            git_text(&workspace, ["symbolic-ref", "--short", "HEAD"])
                .await
                .expect("branch"),
            "chosen"
        );
    }
}
