use std::{
    ffi::OsString,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{
    git::{git_detail, validate_commit_id},
    ApplicationResult, EndpointApplicationError, EndpointCommandHandler,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExecutionWorktree {
    workspace_id: String,
    repository: PathBuf,
    path: PathBuf,
}

impl ExecutionWorktree {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }
}

impl EndpointCommandHandler {
    pub(crate) async fn create_execution_worktree(
        &self,
        execution_root: &Path,
        workspace_id: &str,
        repo_url: &str,
        commit_sha: &str,
        dispatch_id: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<ExecutionWorktree> {
        validate_commit_id(commit_sha)?;
        let workspace_uuid = Uuid::parse_str(workspace_id).map_err(|_| {
            EndpointApplicationError::known_failed_precondition(
                "invalid_workspace",
                "workspace_id must be a UUID",
            )
        })?;
        let dispatch_uuid = Uuid::parse_str(dispatch_id).map_err(|_| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_dispatch",
                "dispatch_id must be a UUID",
            )
        })?;
        validate_execution_root(execution_root)?;
        let workspace = self.workspaces.get(workspace_id).ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "workspace_unavailable",
                format!("workspace {workspace_id} is not enrolled on this endpoint"),
            )
        })?;
        let enrolled_repo = workspace.repo_url.as_deref().ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "workspace_repository_unavailable",
                format!("workspace {workspace_id} has no canonical repository"),
            )
        })?;
        if athena_core_control::normalize_repo_identity(enrolled_repo)
            != athena_core_control::normalize_repo_identity(repo_url)
        {
            return Err(EndpointApplicationError::known_failed_precondition(
                "workspace_repository_mismatch",
                "process assignment repository does not match its enrolled workspace",
            ));
        }
        let workspace_lock = self.workspace_locks.get(workspace_id).ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "workspace_unavailable",
                format!("workspace {workspace_id} has no operation lane"),
            )
        })?;
        let _operation = workspace_lock.lock().await;
        let fetch_url = self
            .git
            .resolve_fetch_url(
                &workspace.local_path,
                &workspace.canonical_remote_name,
                enrolled_repo,
                cancellation,
            )
            .await?;

        create_private_directory(execution_root).await?;
        let workspace_key = workspace_uuid.to_string();
        let repository_root = execution_root.join("repositories");
        let worktree_root = execution_root.join("worktrees").join(&workspace_key);
        create_private_directory(&repository_root).await?;
        create_private_directory(&worktree_root).await?;
        let repository = repository_root.join(format!("{workspace_key}.git"));

        self.ensure_execution_repository(
            &fetch_url,
            workspace,
            commit_sha,
            &repository_root,
            &repository,
            cancellation,
        )
        .await?;

        let worktree = worktree_root.join(dispatch_uuid.to_string());
        if worktree.exists() {
            return Err(EndpointApplicationError::known_failed_precondition(
                "dispatch_worktree_exists",
                "dispatch execution worktree already exists",
            ));
        }
        let _ = self
            .git
            .checked(&repository, ["worktree", "prune"], cancellation)
            .await?;
        let materialized = async {
            let output = self
                .git
                .run(
                    &repository,
                    [
                        OsString::from("worktree"),
                        OsString::from("add"),
                        OsString::from("--detach"),
                        worktree.as_os_str().to_os_string(),
                        OsString::from(commit_sha),
                    ],
                    cancellation,
                )
                .await?;
            if !output.success {
                return Err(EndpointApplicationError::known_unavailable(
                    "execution_worktree_create_failed",
                    git_detail(&output),
                ));
            }
            let head = self
                .git
                .optional_text(&worktree, ["rev-parse", "HEAD"], cancellation)
                .await?
                .ok_or_else(|| {
                    EndpointApplicationError::known_failed_precondition(
                        "execution_worktree_invalid",
                        "execution worktree has no HEAD commit",
                    )
                })?;
            let branch = self
                .git
                .optional_text(&worktree, ["symbolic-ref", "-q", "HEAD"], cancellation)
                .await?;
            if !head.eq_ignore_ascii_case(commit_sha) || branch.is_some() {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "execution_worktree_invalid",
                    "execution worktree is not detached at the requested commit",
                ));
            }
            Ok(())
        }
        .await;
        if let Err(error) = materialized {
            let cleanup = CancellationToken::new();
            self.remove_execution_path(&repository, &worktree, &cleanup)
                .await
                .map_err(|cleanup| {
                    EndpointApplicationError::known_unavailable(
                        "execution_worktree_cleanup_failed",
                        format!("{error}; cleanup failed: {cleanup}"),
                    )
                })?;
            return Err(error);
        }
        Ok(ExecutionWorktree {
            workspace_id: workspace_key,
            repository,
            path: worktree,
        })
    }

    /// Remove every attempt checkout left by a previous endpoint process while
    /// retaining the reusable repository caches. Call this only during fresh-
    /// process recovery, after recovered processes have stopped and before
    /// accepting new execution work.
    pub(crate) async fn sweep_execution_worktrees(
        &self,
        execution_root: &Path,
    ) -> ApplicationResult<()> {
        validate_execution_root(execution_root)?;
        create_private_directory(execution_root).await?;
        let worktree_root = execution_root.join("worktrees");
        remove_owned_entry(&worktree_root).await?;
        create_private_directory(&worktree_root).await?;

        let repository_root = execution_root.join("repositories");
        create_private_directory(&repository_root).await?;
        let mut repositories = tokio::fs::read_dir(&repository_root)
            .await
            .map_err(|error| execution_io_error(&repository_root, error))?;
        let cleanup = CancellationToken::new();
        while let Some(entry) = repositories
            .next_entry()
            .await
            .map_err(|error| execution_io_error(&repository_root, error))?
        {
            let path = entry.path();
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.ends_with(".staging.git") {
                remove_owned_entry(&path).await?;
                continue;
            }
            if name.ends_with(".git")
                && self
                    .execution_repository_is_valid(&path, &cleanup)
                    .await
                    .unwrap_or(false)
            {
                let _ = self.git.run(&path, ["worktree", "prune"], &cleanup).await;
            }
        }
        Ok(())
    }

    pub(crate) async fn remove_execution_worktree(
        &self,
        worktree: &ExecutionWorktree,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        let workspace_lock = self
            .workspace_locks
            .get(&worktree.workspace_id)
            .ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "workspace_unavailable",
                    format!("workspace {} has no operation lane", worktree.workspace_id),
                )
            })?;
        let _operation = workspace_lock.lock().await;
        self.remove_execution_path(&worktree.repository, &worktree.path, cancellation)
            .await
    }

    async fn ensure_execution_repository(
        &self,
        fetch_url: &str,
        workspace: &super::WorkspaceRecord,
        commit_sha: &str,
        repository_root: &Path,
        repository: &Path,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        let repository_needs_rebuild = !self
            .execution_repository_is_valid(repository, cancellation)
            .await?;
        if repository_needs_rebuild {
            remove_owned_entry(repository).await?;
            self.create_execution_repository(
                repository_root,
                repository,
                if commit_sha.len() == 64 {
                    "sha256"
                } else {
                    "sha1"
                },
                cancellation,
            )
            .await?;
        }
        if self
            .git
            .run(
                repository,
                ["cat-file", "-e", &format!("{commit_sha}^{{commit}}")],
                cancellation,
            )
            .await?
            .success
        {
            return Ok(());
        }
        let transport = self
            .git
            .transport_config(
                &workspace.local_path,
                &workspace.canonical_remote_name,
                cancellation,
            )
            .await?;
        // Retain the workspace working directory for relative SSH keys/helpers,
        // while every Git write is explicitly directed to the isolated cache.
        let git_dir = [
            OsString::from("--git-dir"),
            repository.as_os_str().to_owned(),
        ];
        let mut fetch = self
            .git
            .run_configured(
                &workspace.local_path,
                git_dir.iter().cloned().chain(
                    [
                        "fetch",
                        "--no-tags",
                        "--no-recurse-submodules",
                        "--",
                        fetch_url,
                        commit_sha,
                    ]
                    .map(OsString::from),
                ),
                Some(&transport),
                cancellation,
            )
            .await
            .map_err(|mut error| {
                error.message = format!(
                    "fetching pinned commit {commit_sha} from the enrolled workspace remote: {}",
                    error.message
                );
                error
            })?;
        let fetch_error = String::from_utf8_lossy(&fetch.stderr);
        if !fetch.success
            && (fetch_error.contains("unadvertised object")
                || fetch_error.contains("not our ref")
                || fetch_error.contains("couldn't find remote ref"))
        {
            // One advertised-ref fetch supports servers that decline direct
            // object wants. All refs belong to the execution cache; the exact
            // requested commit is still verified below, never replaced by a tip.
            fetch = self
                .git
                .run_configured(
                    &workspace.local_path,
                    git_dir.iter().cloned().chain(
                        [
                            "fetch",
                            "--no-tags",
                            "--no-recurse-submodules",
                            "--",
                            fetch_url,
                            "+refs/heads/*:refs/remotes/execution/*",
                            "+refs/tags/*:refs/tags/*",
                        ]
                        .map(OsString::from),
                    ),
                    Some(&transport),
                    cancellation,
                )
                .await?;
        }
        if !fetch.success {
            return Err(EndpointApplicationError::known_unavailable(
                "execution_commit_fetch_failed",
                format!(
                    "could not fetch pinned commit {commit_sha} from the enrolled workspace remote; \
                     verify endpoint Git credentials, remote access, and commit publication: {}",
                    git_detail(&fetch).replace(fetch_url, "<configured remote>")
                ),
            ));
        }
        let commit = self
            .git
            .run(
                repository,
                ["cat-file", "-e", &format!("{commit_sha}^{{commit}}")],
                cancellation,
            )
            .await?;
        if !commit.success {
            return Err(EndpointApplicationError::known_unavailable(
                "execution_commit_unavailable",
                format!(
                    "fetch completed but pinned commit {commit_sha} is unavailable in the execution cache: {}",
                    git_detail(&commit)
                ),
            ));
        }
        Ok(())
    }

    async fn create_execution_repository(
        &self,
        repository_root: &Path,
        repository: &Path,
        object_format: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        let workspace_key = repository
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".git"))
            .ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "invalid_execution_repository",
                    "execution repository path has no workspace identity",
                )
            })?;
        Uuid::parse_str(workspace_key).map_err(|_| {
            EndpointApplicationError::known_failed_precondition(
                "invalid_execution_repository",
                "execution repository path has an invalid workspace identity",
            )
        })?;
        let staging = repository_root.join(format!(".{workspace_key}.staging.git"));
        remove_owned_entry(&staging).await?;

        let initialized = async {
            let output = self
                .git
                .run(
                    repository_root,
                    [
                        OsString::from("init"),
                        OsString::from("--bare"),
                        OsString::from(format!("--object-format={object_format}")),
                        staging.as_os_str().to_os_string(),
                    ],
                    cancellation,
                )
                .await?;
            if !output.success {
                return Err(EndpointApplicationError::known_unavailable(
                    "execution_repository_init_failed",
                    git_detail(&output),
                ));
            }
            if !self
                .execution_repository_is_valid(&staging, cancellation)
                .await?
            {
                return Err(EndpointApplicationError::known_unavailable(
                    "execution_repository_init_failed",
                    "Git init did not produce a bare repository",
                ));
            }
            tokio::fs::rename(&staging, repository)
                .await
                .map_err(|error| execution_io_error(repository, error))?;
            Ok(())
        }
        .await;
        if let Err(error) = initialized {
            remove_owned_entry(&staging).await.map_err(|cleanup| {
                EndpointApplicationError::known_unavailable(
                    "execution_repository_cleanup_failed",
                    format!("{error}; staging cleanup failed: {cleanup}"),
                )
            })?;
            return Err(error);
        }
        Ok(())
    }

    async fn execution_repository_is_valid(
        &self,
        repository: &Path,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<bool> {
        let metadata = match tokio::fs::symlink_metadata(repository).await {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(execution_io_error(repository, error)),
        };
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Ok(false);
        }
        let output = self
            .git
            .run(
                repository,
                ["rev-parse", "--is-bare-repository"],
                cancellation,
            )
            .await?;
        Ok(output.success && String::from_utf8_lossy(&output.stdout).trim() == "true")
    }

    async fn remove_execution_path(
        &self,
        repository: &Path,
        worktree: &Path,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        validate_owned_worktree_path(repository, worktree)?;
        let removed_by_git = self
            .git
            .run(
                repository,
                [
                    OsString::from("worktree"),
                    OsString::from("remove"),
                    OsString::from("--force"),
                    worktree.as_os_str().to_os_string(),
                ],
                cancellation,
            )
            .await
            .is_ok_and(|output| output.success);
        if !removed_by_git {
            remove_owned_entry(worktree).await?;
        }
        let cleanup = CancellationToken::new();
        if self
            .execution_repository_is_valid(repository, &cleanup)
            .await
            .unwrap_or(false)
        {
            let _ = self
                .git
                .run(repository, ["worktree", "prune"], &cleanup)
                .await;
        }
        Ok(())
    }
}

fn validate_execution_root(execution_root: &Path) -> ApplicationResult<()> {
    if execution_root.is_absolute() {
        Ok(())
    } else {
        Err(EndpointApplicationError::known_invalid_argument(
            "invalid_execution_root",
            "execution worktree root must be absolute",
        ))
    }
}

fn validate_owned_worktree_path(repository: &Path, worktree: &Path) -> ApplicationResult<()> {
    let execution_root = repository
        .parent()
        .and_then(Path::parent)
        .ok_or_else(invalid_owned_worktree_path)?;
    let workspace = repository
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_suffix(".git"))
        .ok_or_else(invalid_owned_worktree_path)?;
    let workspace_uuid = Uuid::parse_str(workspace).map_err(|_| invalid_owned_worktree_path())?;
    let attempt = worktree
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(invalid_owned_worktree_path)?;
    let attempt_uuid = Uuid::parse_str(attempt).map_err(|_| invalid_owned_worktree_path())?;
    let expected_repository = execution_root
        .join("repositories")
        .join(format!("{workspace_uuid}.git"));
    let expected_worktree = execution_root
        .join("worktrees")
        .join(workspace_uuid.to_string())
        .join(attempt_uuid.to_string());
    if execution_root.is_absolute()
        && repository == expected_repository
        && worktree == expected_worktree
    {
        Ok(())
    } else {
        Err(invalid_owned_worktree_path())
    }
}

fn invalid_owned_worktree_path() -> super::EndpointApplicationError {
    EndpointApplicationError::known_invalid_argument(
        "invalid_execution_worktree",
        "execution worktree path is outside the runtime-owned layout",
    )
}

async fn remove_owned_entry(path: &Path) -> ApplicationResult<()> {
    let metadata = match tokio::fs::symlink_metadata(path).await {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(execution_io_error(path, error)),
    };
    let result = if metadata.is_dir() && !metadata.file_type().is_symlink() {
        tokio::fs::remove_dir_all(path).await
    } else {
        tokio::fs::remove_file(path).await
    };
    match result {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(execution_io_error(path, error)),
    }
}

fn execution_io_error(path: &Path, error: std::io::Error) -> super::EndpointApplicationError {
    EndpointApplicationError::known_unavailable(
        "execution_worktree_io_failed",
        format!("{}: {error}", path.display()),
    )
}

async fn create_private_directory(path: &Path) -> ApplicationResult<()> {
    tokio::fs::create_dir_all(path).await.map_err(|error| {
        EndpointApplicationError::known_unavailable(
            "execution_worktree_io_failed",
            format!("could not create {}: {error}", path.display()),
        )
    })?;
    let metadata = tokio::fs::symlink_metadata(path)
        .await
        .map_err(|error| execution_io_error(path, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "execution_worktree_io_failed",
            format!("{} is not an owned directory", path.display()),
        ));
    }
    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .await
        .map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "execution_worktree_io_failed",
                format!("could not protect {}: {error}", path.display()),
            )
        })
}

#[cfg(test)]
mod tests;
