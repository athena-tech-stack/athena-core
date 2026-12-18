use std::{
    ffi::{OsStr, OsString},
    io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use nix::{
    sys::signal::{killpg, Signal},
    unistd::Pid,
};
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use super::{materialization_outcome_ambiguous, ApplicationResult, EndpointApplicationError};
use crate::process_environment::git_process_environment;

const GIT_TIMEOUT: Duration = Duration::from_secs(60);
const GIT_OUTPUT_LIMIT: usize = 128 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(super) struct GitRunner {
    timeout: Duration,
}

#[derive(Debug)]
pub(super) struct GitOutput {
    pub success: bool,
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct GitStatus {
    pub branch: String,
    pub head: Option<String>,
    pub dirty: bool,
    pub changed_paths: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct GitWorktree {
    pub path: PathBuf,
    pub branch: Option<String>,
}

fn parse_worktrees(output: &[u8]) -> ApplicationResult<Vec<GitWorktree>> {
    let mut worktrees = Vec::new();
    let mut current: Option<GitWorktree> = None;
    for field in output.split(|byte| *byte == 0) {
        if field.is_empty() {
            if let Some(worktree) = current.take() {
                worktrees.push(worktree);
            }
            continue;
        }
        let text = std::str::from_utf8(field).map_err(|_| {
            EndpointApplicationError::known_failed_precondition(
                "invalid_worktree",
                "Git worktree paths and branches must be UTF-8",
            )
        })?;
        if let Some(path) = text.strip_prefix("worktree ") {
            current = Some(GitWorktree {
                path: PathBuf::from(path),
                branch: None,
            });
        } else if let Some(branch) = text
            .strip_prefix("branch ")
            .and_then(crate::git_refs::branch_name)
        {
            if let Some(worktree) = current.as_mut() {
                worktree.branch = Some(branch.to_owned());
            }
        }
    }
    if let Some(worktree) = current {
        worktrees.push(worktree);
    }
    Ok(worktrees)
}

impl Default for GitRunner {
    fn default() -> Self {
        Self {
            timeout: GIT_TIMEOUT,
        }
    }
}

impl GitRunner {
    /// Evaluate includes in the enrolled checkout (including includeIf.gitdir),
    /// then carry only transport settings into the isolated execution fetch.
    pub(super) async fn transport_config(
        &self,
        root: &Path,
        remote: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<Vec<(String, String)>> {
        let output = self
            .checked(
                root,
                ["config", "--null", "--list", "--includes"],
                cancellation,
            )
            .await?;
        let config = String::from_utf8(output).map_err(|_| {
            EndpointApplicationError::known_failed_precondition(
                "execution_transport_config_invalid",
                "Git transport configuration is not UTF-8",
            )
        })?;
        let mut settings = Vec::new();
        for entry in config.split('\0').filter(|entry| !entry.is_empty()) {
            let (key, value) = entry.split_once('\n').unwrap_or((entry, "true"));
            let key = if key == format!("remote.{remote}.proxy") {
                "http.proxy"
            } else if key == format!("remote.{remote}.proxyauthmethod") {
                "http.proxyauthmethod"
            } else {
                key
            };
            if key.starts_with("http.")
                || key.starts_with("credential.")
                || key.starts_with("protocol.")
                || matches!(
                    key,
                    "core.sshcommand" | "core.gitproxy" | "core.askpass" | "ssh.variant"
                )
            {
                settings.push((key.to_owned(), value.to_owned()));
            }
        }
        Ok(settings)
    }

    /// Resolve the configured fetch transport without confusing it with the
    /// protocol-independent repository identity carried by an assignment.
    pub(super) async fn resolve_fetch_url(
        &self,
        root: &Path,
        remote: &str,
        repository_identity: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<String> {
        // Git selects the first fetch URL and expands insteadOf rules here.
        let output = self
            .run(root, ["remote", "get-url", "--", remote], cancellation)
            .await?;
        if !output.success {
            return Err(EndpointApplicationError::known_failed_precondition(
                "execution_remote_unavailable",
                format!(
                    "could not resolve enrolled fetch remote '{remote}': {}",
                    git_detail(&output)
                ),
            ));
        }
        let urls = super::remote_urls(root, &output.stdout)?;
        let [url] = urls.as_slice() else {
            return Err(EndpointApplicationError::known_failed_precondition(
                "execution_remote_unavailable",
                format!("enrolled fetch remote '{remote}' must resolve to one URL"),
            ));
        };
        if athena_core_control::normalize_repo_identity(url)
            != athena_core_control::normalize_repo_identity(repository_identity)
        {
            return Err(EndpointApplicationError::known_failed_precondition(
                "repository_identity_mismatch",
                format!("fetch remote '{remote}' does not match the enrolled repository"),
            ));
        }
        Ok(url.clone())
    }

    pub(super) async fn verify_remote_fetch_access(
        &self,
        root: &Path,
        remote: &str,
        repository_identity: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        let fetch_url = self
            .resolve_fetch_url(root, remote, repository_identity, cancellation)
            .await?;
        let transport = self.transport_config(root, remote, cancellation).await?;
        let output = self
            .run_configured(
                root,
                ["ls-remote", "--", &fetch_url, "HEAD"],
                Some(&transport),
                cancellation,
            )
            .await
            .map_err(|mut error| {
                error.message = format!(
                    "verifying remote fetch access for '{remote}': {}",
                    error.message
                );
                error
            })?;
        if !output.success {
            return Err(EndpointApplicationError::known_failed_precondition(
                "execution_remote_fetch_failed",
                format!(
                    "cannot fetch from enrolled workspace remote '{remote}'; \
                     verify endpoint Git credentials, SSH host keys, and remote access \
                     (or pass --limit 0 for sync-only mode): {}",
                    git_detail(&output).replace(&fetch_url, "<configured remote>")
                ),
            ));
        }
        Ok(())
    }

    pub(super) async fn require_commit_identity(
        &self,
        root: &Path,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        for (variable, label) in [
            ("GIT_AUTHOR_IDENT", "author"),
            ("GIT_COMMITTER_IDENT", "committer"),
        ] {
            let output = self.run(root, ["var", variable], cancellation).await?;
            if !output.success {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "git_identity_missing",
                    format!(
                        "Git {label} identity is not configured: {}",
                        git_detail(&output)
                    ),
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn run<I, S>(
        &self,
        root: &Path,
        arguments: I,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<GitOutput>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.run_configured(root, arguments, None, cancellation)
            .await
    }

    pub(super) async fn run_configured<I, S>(
        &self,
        root: &Path,
        arguments: I,
        transport: Option<&[(String, String)]>,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<GitOutput>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let arguments = arguments
            .into_iter()
            .map(|argument| argument.as_ref().to_os_string())
            .collect::<Vec<_>>();
        let mut command = Command::new("git");
        command
            .args(["-c", "core.hooksPath=/dev/null"])
            .arg("-C")
            .arg(root)
            .args(&arguments)
            .env_clear()
            .envs(git_process_environment())
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        if let Some(settings) = transport {
            // The snapshot already contains applicable system/global values in
            // order. Reading them again would duplicate multivalued helpers and
            // headers. Keep credentials out of argv and the cache's config file.
            command
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .env("LC_ALL", "C")
                .env("GIT_CONFIG_COUNT", settings.len().to_string());
            for (index, (key, value)) in settings.iter().enumerate() {
                command
                    .env(format!("GIT_CONFIG_KEY_{index}"), key)
                    .env(format!("GIT_CONFIG_VALUE_{index}"), value);
            }
        }
        // Git may launch credential helpers, ssh, or hooks. They are part of
        // this bounded operation and must not outlive cancellation.
        unsafe {
            command.pre_exec(|| {
                if libc::setpgid(0, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = command.spawn().map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "git_start_failed",
                format!("could not start Git: {error}"),
            )
        })?;
        let process_group_id = child
            .id()
            .and_then(|pid| i32::try_from(pid).ok())
            .ok_or_else(|| {
                EndpointApplicationError::outcome_unknown(
                    athena_core_control::FailureKind::Unavailable,
                    "git_process_identity_unknown",
                    "Git started without a process-group identity",
                    true,
                )
            })?;
        let mut process_group = ProcessGroupGuard::new(process_group_id);
        let output = tokio::select! {
            _ = cancellation.cancelled() => {
                return Err(EndpointApplicationError::known_failed_precondition(
                               "cancelled",
                               "endpoint command was cancelled",
                           ));
            }
            _ = tokio::time::sleep(self.timeout) => {
                return Err(EndpointApplicationError::known_unavailable(
                               "git_timeout",
                               format!("Git operation timed out after {}s", self.timeout.as_secs()),
                           ));
            }
            output = child.wait_with_output() => output.map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "git_io_failed",
                    format!("could not collect Git output: {error}"),
                )
            })?,
        };
        process_group.terminate();
        let exit_code = output.status.code().ok_or_else(|| {
            EndpointApplicationError::outcome_unknown(
                athena_core_control::FailureKind::Unavailable,
                "git_interrupted",
                "Git was terminated without a normal exit status",
                true,
            )
        })?;
        if output.stdout.len() > GIT_OUTPUT_LIMIT || output.stderr.len() > GIT_OUTPUT_LIMIT {
            return Err(EndpointApplicationError::known_resource_exhausted(
                "git_output_too_large",
                format!("Git output exceeded {GIT_OUTPUT_LIMIT} bytes"),
            ));
        }
        Ok(GitOutput {
            success: output.status.success(),
            exit_code,
            stdout: output.stdout,
            stderr: output.stderr,
        })
    }

    pub(super) async fn checked<I, S>(
        &self,
        root: &Path,
        arguments: I,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<Vec<u8>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let output = self.run(root, arguments, cancellation).await?;
        if output.success {
            return Ok(output.stdout);
        }
        Err(EndpointApplicationError::known_failed_precondition(
            "git_failed",
            git_detail(&output),
        ))
    }

    pub(super) async fn optional_text<I, S>(
        &self,
        root: &Path,
        arguments: I,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<Option<String>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let output = self.run(root, arguments, cancellation).await?;
        if !output.success {
            return Ok(None);
        }
        let value = String::from_utf8(output.stdout).map_err(|error| {
            EndpointApplicationError::known_internal(
                "git_invalid_output",
                format!("Git returned non-UTF-8 output: {error}"),
            )
        })?;
        Ok(Some(value.trim().to_owned()).filter(|value| !value.is_empty()))
    }

    pub(super) async fn status(
        &self,
        root: &Path,
        expected_branch: Option<&str>,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<GitStatus> {
        let reference = self
            .optional_text(root, ["symbolic-ref", "HEAD"], cancellation)
            .await?
            .ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "detached_head",
                    "materialization HEAD is detached",
                )
            })?;
        let branch = crate::git_refs::branch_name(&reference).ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "invalid_branch",
                "materialization HEAD must refer to a branch",
            )
        })?;
        if let Some(expected_branch) = expected_branch {
            if branch != expected_branch {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "stale_materialization",
                    format!("materialization branch is '{branch}', expected '{expected_branch}'"),
                ));
            }
        }
        let head = self
            .optional_text(root, ["rev-parse", "HEAD"], cancellation)
            .await?;
        let porcelain = self
            .checked(
                root,
                ["status", "--porcelain=v1", "--untracked-files=all", "-z"],
                cancellation,
            )
            .await?;
        let changed_paths = parse_porcelain_paths(&porcelain);
        Ok(GitStatus {
            branch: branch.to_owned(),
            head,
            dirty: !porcelain.is_empty(),
            changed_paths,
        })
    }

    pub(super) async fn is_ancestor(
        &self,
        root: &Path,
        ancestor: &str,
        descendant: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<bool> {
        let output = self
            .run(
                root,
                ["merge-base", "--is-ancestor", ancestor, descendant],
                cancellation,
            )
            .await?;
        match output.exit_code {
            0 => Ok(true),
            1 => Ok(false),
            _ => Err(EndpointApplicationError::known_failed_precondition(
                "git_failed",
                super::git_detail(&output),
            )),
        }
    }

    pub(super) async fn validate_branch(
        &self,
        root: &Path,
        branch: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        if branch.trim() != branch || branch.is_empty() {
            return Err(EndpointApplicationError::known_invalid_argument(
                "invalid_branch",
                "branch_name must be a non-empty trimmed Git branch",
            ));
        }
        let output = self
            .run(root, ["check-ref-format", "--branch", branch], cancellation)
            .await?;
        if output.success {
            Ok(())
        } else {
            Err(EndpointApplicationError::known_invalid_argument(
                "invalid_branch",
                git_detail(&output),
            ))
        }
    }

    pub(super) async fn ensure_commit(
        &self,
        root: &Path,
        remote: &str,
        commit: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        validate_commit_id(commit)?;
        if self.commit_exists(root, commit, cancellation).await? {
            return Ok(());
        }
        // Materialization pins a commit, not a remote branch. The destination
        // branch may be new and need not exist on the remote at all.
        let fetch = self
            .run(root, ["fetch", "--no-tags", remote, commit], cancellation)
            .await?;
        if !fetch.success {
            return Err(EndpointApplicationError::known_failed_precondition(
                "head_unreachable",
                format!(
                    "could not fetch requested head commit {commit}: {}",
                    git_detail(&fetch)
                ),
            ));
        }
        if !self.commit_exists(root, commit, cancellation).await? {
            return Err(EndpointApplicationError::known_failed_precondition(
                "head_unreachable",
                format!("fetch completed but requested head commit {commit} is unavailable on this endpoint"),
            ));
        }
        Ok(())
    }

    async fn commit_exists(
        &self,
        root: &Path,
        commit: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<bool> {
        Ok(self
            .run(
                root,
                ["cat-file", "-e", &format!("{commit}^{{commit}}")],
                cancellation,
            )
            .await?
            .success)
    }

    pub(super) async fn create_worktree(
        &self,
        repository_root: &Path,
        worktree_path: &Path,
        branch: &str,
        commit: &str,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        self.validate_branch(repository_root, branch, cancellation)
            .await?;
        let _ = self
            .checked(repository_root, ["worktree", "prune"], cancellation)
            .await?;
        let worktrees = self
            .checked(
                repository_root,
                ["worktree", "list", "--porcelain", "-z"],
                cancellation,
            )
            .await?;
        let checked_out_branch = format!("branch refs/heads/{branch}");
        if worktrees
            .split(|byte| *byte == 0)
            .any(|field| field == checked_out_branch.as_bytes())
        {
            return Err(EndpointApplicationError::known_conflict(
                "existing_worktree_conflict",
                format!(
                    "branch '{branch}' is already checked out in this clone; use the endpoint that owns its worktree or sync an independent clone"
                ),
            ));
        }
        let branch_ref = format!("refs/heads/{branch}^{{commit}}");
        let existing = self
            .optional_text(
                repository_root,
                ["rev-parse", "--verify", &branch_ref],
                cancellation,
            )
            .await?;
        let arguments = match existing {
            Some(existing) if existing != commit => {
                return Err(EndpointApplicationError::known_conflict(
                    "branch_conflict",
                    format!(
                        "local branch '{branch}' points at {existing}, not requested commit {commit}"
                    ),
                ));
            }
            Some(_) => vec![
                OsString::from("worktree"),
                OsString::from("add"),
                worktree_path.as_os_str().to_os_string(),
                OsString::from(branch),
            ],
            None => vec![
                OsString::from("worktree"),
                OsString::from("add"),
                OsString::from("-b"),
                OsString::from(branch),
                worktree_path.as_os_str().to_os_string(),
                OsString::from(commit),
            ],
        };
        // `git worktree add` can publish the worktree and still fail while
        // collecting its terminal status. From this point no ordinary Git
        // error proves that the requested path was left untouched.
        let output = self
            .run(repository_root, arguments, cancellation)
            .await
            .map_err(materialization_outcome_ambiguous)?;
        if !output.success {
            return Err(materialization_outcome_ambiguous(
                EndpointApplicationError::known_failed_precondition(
                    "worktree_create_failed",
                    git_detail(&output),
                ),
            ));
        }
        self.install_authoring_exclude(worktree_path, cancellation)
            .await
            .map_err(materialization_outcome_ambiguous)
    }

    pub(super) async fn install_authoring_exclude(
        &self,
        worktree_path: &Path,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        let raw_git_dir = self
            .optional_text(worktree_path, ["rev-parse", "--git-dir"], cancellation)
            .await?
            .ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "worktree_invalid",
                    "created worktree has no Git directory",
                )
            })?;
        let git_dir = if Path::new(&raw_git_dir).is_absolute() {
            PathBuf::from(raw_git_dir)
        } else {
            worktree_path.join(raw_git_dir)
        };
        let exclude_path = git_dir.join("athena-authoring-context-exclude");
        tokio::fs::write(&exclude_path, ".athena/\n.athena-patch-*.tmp\n")
            .await
            .map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "worktree_config_failed",
                    format!("could not write {}: {error}", exclude_path.display()),
                )
            })?;
        let _ = self
            .checked(
                worktree_path,
                ["config", "extensions.worktreeConfig", "true"],
                cancellation,
            )
            .await?;
        let arguments = vec![
            OsString::from("config"),
            OsString::from("--worktree"),
            OsString::from("core.excludesfile"),
            exclude_path.as_os_str().to_os_string(),
        ];
        let _ = self.checked(worktree_path, arguments, cancellation).await?;
        Ok(())
    }

    pub(super) async fn registered_worktrees(
        &self,
        repository_root: &Path,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<Vec<GitWorktree>> {
        let output = self
            .checked(
                repository_root,
                ["worktree", "list", "--porcelain", "-z"],
                cancellation,
            )
            .await?;
        parse_worktrees(&output)
    }

    pub(super) async fn is_registered_worktree(
        &self,
        repository_root: &Path,
        expected_path: &Path,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<bool> {
        Ok(self
            .registered_worktrees(repository_root, cancellation)
            .await?
            .iter()
            .any(|worktree| worktree.path.canonicalize().ok().as_deref() == Some(expected_path)))
    }

    pub(super) async fn remove_worktree(
        &self,
        repository_root: &Path,
        worktree_path: &Path,
        force: bool,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        let mut arguments = vec![OsString::from("worktree"), OsString::from("remove")];
        if force {
            arguments.push(OsString::from("--force"));
        }
        arguments.push(worktree_path.as_os_str().to_os_string());
        let output = self.run(repository_root, arguments, cancellation).await?;
        if !output.success {
            return Err(EndpointApplicationError::known_failed_precondition(
                "worktree_remove_failed",
                git_detail(&output),
            ));
        }
        let _ = self
            .checked(repository_root, ["worktree", "prune"], cancellation)
            .await?;
        Ok(())
    }
}

fn parse_porcelain_paths(raw: &[u8]) -> Vec<String> {
    let fields = raw
        .split(|byte| *byte == 0)
        .filter(|field| !field.is_empty())
        .collect::<Vec<_>>();
    let mut paths = Vec::new();
    let mut index = 0;
    while index < fields.len() {
        let field = fields[index];
        if field.len() < 4 {
            index += 1;
            continue;
        }
        let status = &field[..2];
        paths.push(String::from_utf8_lossy(&field[3..]).into_owned());
        if status.iter().any(|value| matches!(*value, b'R' | b'C')) && index + 1 < fields.len() {
            index += 1;
            paths.push(String::from_utf8_lossy(fields[index]).into_owned());
        }
        index += 1;
    }
    paths.sort();
    paths.dedup();
    paths
}

pub(super) fn validate_commit_id(commit: &str) -> ApplicationResult<()> {
    if matches!(commit.len(), 40 | 64) && commit.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(EndpointApplicationError::known_invalid_argument(
            "invalid_commit",
            "commit_sha must be one exact hexadecimal Git object ID",
        ))
    }
}

pub(super) fn git_detail(output: &GitOutput) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if !stderr.is_empty() {
        return stderr;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if !stdout.is_empty() {
        stdout
    } else {
        "Git command failed".to_owned()
    }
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
    fn worktree_discovery_preserves_paths_and_distinguishes_detached_checkouts() {
        let entries = parse_worktrees(
            b"worktree /repo\0HEAD abc\0branch refs/heads/main\0\0worktree /arbitrary path\ncheckout\0HEAD def\0branch refs/heads/session/example\0locked reason\0\0worktree /attempt\0HEAD def\0detached\0\0",
        )
        .unwrap();
        assert_eq!(
            entries,
            vec![
                GitWorktree {
                    path: "/repo".into(),
                    branch: Some("main".into())
                },
                GitWorktree {
                    path: "/arbitrary path\ncheckout".into(),
                    branch: Some("session/example".into())
                },
                GitWorktree {
                    path: "/attempt".into(),
                    branch: None
                },
            ]
        );
    }

    #[tokio::test]
    async fn materialization_fetches_pinned_seed_without_advancing_parent() {
        let directory = tempfile::tempdir().unwrap();
        let remote = directory.path().join("remote");
        let local = directory.path().join("local");
        let child = directory.path().join("child");
        std::fs::create_dir(&remote).unwrap();
        let git = GitRunner::default();
        let cancellation = CancellationToken::new();
        git.checked(&remote, ["init", "-b", "seed"], &cancellation)
            .await
            .unwrap();
        for (key, value) in [("user.name", "Test"), ("user.email", "test@example.com")] {
            git.checked(&remote, ["config", key, value], &cancellation)
                .await
                .unwrap();
        }
        let mut commits = Vec::new();
        for version in ["old", "pinned", "newer"] {
            std::fs::write(remote.join("source.txt"), version).unwrap();
            git.checked(&remote, ["add", "source.txt"], &cancellation)
                .await
                .unwrap();
            git.checked(&remote, ["commit", "-m", version], &cancellation)
                .await
                .unwrap();
            commits.push(
                git.optional_text(&remote, ["rev-parse", "HEAD"], &cancellation)
                    .await
                    .unwrap()
                    .unwrap(),
            );
            if version == "old" {
                git.checked(
                    directory.path(),
                    ["clone", "--no-local", "remote", "local"],
                    &cancellation,
                )
                .await
                .unwrap();
            }
        }
        // The parent may have uncommitted work; obtaining objects must not move
        // its branch or touch its files. The child branch exists nowhere yet.
        std::fs::write(local.join("source.txt"), "parent edits").unwrap();
        assert!(!git
            .commit_exists(&local, &commits[1], &cancellation)
            .await
            .unwrap());
        git.ensure_commit(&local, "origin", &commits[1], &cancellation)
            .await
            .unwrap();
        git.create_worktree(&local, &child, "candidate", &commits[1], &cancellation)
            .await
            .unwrap();
        let parent = git
            .status(&local, Some("seed"), &cancellation)
            .await
            .unwrap();
        assert_eq!(parent.head.as_deref(), Some(commits[0].as_str()));
        assert!(parent.dirty);
        assert_eq!(
            std::fs::read_to_string(local.join("source.txt")).unwrap(),
            "parent edits"
        );
        let candidate = git
            .status(&child, Some("candidate"), &cancellation)
            .await
            .unwrap();
        assert_eq!(candidate.head.as_deref(), Some(commits[1].as_str()));
        assert!(!candidate.dirty);
        assert_eq!(
            std::fs::read_to_string(child.join("source.txt")).unwrap(),
            "pinned"
        );

        // Once present, the exact commit is usable without a working remote.
        git.checked(&local, ["remote", "remove", "origin"], &cancellation)
            .await
            .unwrap();
        git.ensure_commit(&local, "origin", &commits[1], &cancellation)
            .await
            .unwrap();
        let error = git
            .ensure_commit(&local, "origin", &"0".repeat(40), &cancellation)
            .await
            .unwrap_err();
        assert_eq!(error.code, "head_unreachable");
        assert!(error
            .message
            .contains("could not fetch requested head commit"));
        assert!(error.message.contains("origin"));
    }

    #[tokio::test]
    async fn fetch_resolution_preserves_network_transport_and_applies_git_rewrites() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path();
        let git = GitRunner::default();
        let cancellation = CancellationToken::new();
        git.checked(root, ["init"], &cancellation).await.unwrap();
        for url in [
            "https://github.com/acme/project.git",
            "ssh://git@github.com/acme/project.git",
            "git@github.com:acme/project.git",
            "git@github.com:/acme/project.git",
        ] {
            git.checked(root, ["config", "remote.published.url", url], &cancellation)
                .await
                .unwrap();
            assert_eq!(
                git.resolve_fetch_url(root, "published", "github.com/acme/project", &cancellation,)
                    .await
                    .unwrap(),
                url
            );
        }
        git.checked(
            root,
            [
                "config",
                "remote.published.url",
                "athena-test:acme/project.git",
            ],
            &cancellation,
        )
        .await
        .unwrap();
        git.checked(
            root,
            [
                "config",
                "url.https://github.com/.insteadOf",
                "athena-test:",
            ],
            &cancellation,
        )
        .await
        .unwrap();
        assert_eq!(
            git.resolve_fetch_url(root, "published", "github.com/acme/project", &cancellation,)
                .await
                .unwrap(),
            "https://github.com/acme/project.git"
        );
    }

    #[tokio::test]
    async fn verify_remote_fetch_access_accepts_reachable_remote_and_rejects_unreachable_remote() {
        let dir = tempfile::tempdir().unwrap();
        let remote_root = dir.path().join("remote.git");
        let work_root = dir.path().join("work");
        std::fs::create_dir_all(&remote_root).unwrap();
        std::fs::create_dir_all(&work_root).unwrap();
        let git = GitRunner::default();
        let cancellation = CancellationToken::new();

        git.checked(&remote_root, ["init", "--bare"], &cancellation)
            .await
            .unwrap();
        git.checked(&work_root, ["init"], &cancellation)
            .await
            .unwrap();
        let remote_url = format!("file://{}", remote_root.display());
        git.checked(
            &work_root,
            ["remote", "add", "origin", &remote_url],
            &cancellation,
        )
        .await
        .unwrap();

        git.verify_remote_fetch_access(&work_root, "origin", &remote_url, &cancellation)
            .await
            .expect("reachable empty bare remote should pass preflight");

        let missing_url = format!("file://{}/missing.git", dir.path().display());
        git.checked(
            &work_root,
            ["remote", "set-url", "origin", &missing_url],
            &cancellation,
        )
        .await
        .unwrap();
        let error = git
            .verify_remote_fetch_access(&work_root, "origin", &missing_url, &cancellation)
            .await
            .expect_err("missing remote must fail preflight");
        assert_eq!(error.code, "execution_remote_fetch_failed");
        assert!(error
            .message
            .contains("cannot fetch from enrolled workspace remote 'origin'"));
        assert!(!error.message.contains(&missing_url));
    }

    #[test]
    fn porcelain_paths_preserve_renames_and_sort() {
        let parsed = parse_porcelain_paths(b" M z.txt\0R  new.txt\0old.txt\0?? a.txt\0");
        assert_eq!(parsed, ["a.txt", "new.txt", "old.txt", "z.txt"]);
    }

    #[test]
    fn only_exact_git_object_ids_are_accepted() {
        assert!(validate_commit_id(&"a".repeat(40)).is_ok());
        assert!(validate_commit_id(&"b".repeat(64)).is_ok());
        assert!(validate_commit_id("HEAD").is_err());
        assert!(validate_commit_id(&"z".repeat(40)).is_err());
    }
}
