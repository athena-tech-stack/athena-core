use std::{
    collections::BTreeSet,
    fs::File,
    path::{Component, Path, PathBuf},
    process::{Output, Stdio},
};

use flate2::read::GzDecoder;
use sha2::{Digest, Sha256};
use tar::Archive;
use tokio::{io::AsyncReadExt, process::Command};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{git::validate_commit_id, ApplicationResult, EndpointApplicationError};
use crate::process_environment::repository_process_environment;

const ARCHIVE_FILE_NAME: &str = "bundle.tar.gz";
const SCAN_DIRECTORY_NAME: &str = "tree";

/// One exact commit represented by one durable archive and its extracted scan tree.
///
/// The private staging directory remains owned by this value and is removed on drop,
/// including when publication preparation returns early or is cancelled.
#[derive(Debug)]
pub(crate) struct StagedExactRevision {
    staging_root: PathBuf,
    pub(crate) commit_sha: String,
    pub(crate) archive_path: PathBuf,
    pub(crate) scan_root: PathBuf,
    pub(crate) content_hash: String,
    pub(crate) size_bytes: u64,
}

impl Drop for StagedExactRevision {
    fn drop(&mut self) {
        remove_staging_directory(&self.staging_root);
    }
}

/// Package and extract exactly `commit_sha` without consulting worktree contents,
/// daemon-local Git attributes, or daemon-local archive configuration.
pub(crate) async fn stage_exact_revision(
    worktree: &Path,
    commit_sha: &str,
    cancellation: &CancellationToken,
) -> ApplicationResult<StagedExactRevision> {
    validate_commit_id(commit_sha)?;
    check_cancelled(cancellation)?;

    let staging_root = create_staging_directory().await?;
    let mut staging = StagingGuard::new(staging_root.clone());
    let archive_path = staging_root.join(ARCHIVE_FILE_NAME);
    let scan_root = staging_root.join(SCAN_DIRECTORY_NAME);
    create_private_directory(&scan_root).await?;

    let source = prepare_archive_source(worktree, &staging_root, cancellation).await?;
    let output = run_command(
        archive_command(&source, &archive_path, commit_sha),
        cancellation,
        "Git archive",
    )
    .await?;
    if !output.status.success() {
        let completeness = run_command(
            completeness_command(&source, commit_sha),
            cancellation,
            "Git object completeness check",
        )
        .await;
        if completeness.is_ok_and(|output| !output.status.success()) {
            let commit_label = commit_sha.chars().take(64).collect::<String>();
            return Err(EndpointApplicationError::known_failed_precondition(
                "exact_revision_objects_unavailable",
                format!(
                    "cannot publish commit {commit_label} because it or one of its reachable Git \
                     objects is unavailable in this checkout; materialize the complete revision \
                     locally, then retry"
                ),
            ));
        }
        return Err(EndpointApplicationError::known_unavailable(
            "git_archive_failed",
            command_failure_detail(&output),
        ));
    }

    secure_archive(&archive_path).await?;
    let size_bytes = tokio::fs::metadata(&archive_path)
        .await
        .map_err(io_error)?
        .len();
    let content_hash = sha256_file(&archive_path, cancellation).await?;

    // Keep the guard inside the blocking task. If the async caller is dropped,
    // the detached task still owns and eventually removes the staging directory.
    let extraction_archive = archive_path.clone();
    let extraction_root = scan_root.clone();
    let extraction_cancellation = cancellation.clone();
    let (returned_staging, extraction_result) = tokio::task::spawn_blocking(move || {
        let result = extract_archive(
            &extraction_archive,
            &extraction_root,
            &extraction_cancellation,
        );
        (staging, result)
    })
    .await
    .map_err(|error| {
        EndpointApplicationError::known_internal(
            "git_archive_extract_failed",
            format!("exact revision extraction task failed: {error}"),
        )
    })?;
    staging = returned_staging;
    extraction_result?;

    let staging_root = staging.disarm();
    Ok(StagedExactRevision {
        staging_root,
        commit_sha: commit_sha.to_owned(),
        archive_path,
        scan_root,
        content_hash,
        size_bytes,
    })
}

#[derive(Debug)]
struct ArchiveSource {
    git_dir: PathBuf,
    object_directory: PathBuf,
    empty_attributes_path: PathBuf,
    empty_global_config_path: PathBuf,
}

async fn prepare_archive_source(
    worktree: &Path,
    staging_root: &Path,
    cancellation: &CancellationToken,
) -> ApplicationResult<ArchiveSource> {
    let mut inspect = git_command();
    inspect
        .arg("-C")
        .arg(worktree)
        .arg("rev-parse")
        .arg("--path-format=absolute")
        .arg("--git-path")
        .arg("objects")
        .arg("--show-object-format");
    let output = run_command(inspect, cancellation, "Git object storage inspection").await?;
    if !output.status.success() {
        return Err(EndpointApplicationError::known_unavailable(
            "git_archive_source_failed",
            command_failure_detail(&output),
        ));
    }
    let stdout = String::from_utf8(output.stdout).map_err(|error| {
        EndpointApplicationError::known_internal(
            "git_archive_source_invalid",
            format!("Git object storage inspection returned invalid UTF-8: {error}"),
        )
    })?;
    let mut lines = stdout.lines();
    let object_directory = lines
        .next()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .ok_or_else(|| {
            EndpointApplicationError::known_internal(
                "git_archive_source_invalid",
                "Git object storage inspection omitted the object directory",
            )
        })?;
    if !object_directory.is_absolute() {
        return Err(EndpointApplicationError::known_internal(
            "git_archive_source_invalid",
            format!(
                "Git object storage inspection returned a relative path: {}",
                object_directory.display()
            ),
        ));
    }
    let object_format = lines
        .next()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            EndpointApplicationError::known_internal(
                "git_archive_source_invalid",
                "Git object storage inspection omitted the object format",
            )
        })?;
    if !matches!(object_format, "sha1" | "sha256") {
        return Err(EndpointApplicationError::known_internal(
            "git_archive_source_invalid",
            format!("Git reported unsupported object format {object_format}"),
        ));
    }

    let git_dir = staging_root.join("archive.git");
    let empty_template_dir = staging_root.join("empty-git-template");
    let empty_attributes_path = staging_root.join("empty-attributes");
    let empty_global_config_path = staging_root.join("empty-global-gitconfig");
    create_private_directory(&empty_template_dir).await?;
    tokio::fs::write(&empty_attributes_path, b"")
        .await
        .map_err(io_error)?;
    tokio::fs::write(&empty_global_config_path, b"")
        .await
        .map_err(io_error)?;

    // The disposable bare repository contributes no refs, config, or
    // info/attributes. Its object store remains the exact checkout's source of
    // truth, so Git still applies committed .gitattributes from the target tree.
    let mut init = git_command();
    init.env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", &empty_global_config_path)
        .arg("init")
        .arg("--quiet")
        .arg("--bare")
        .arg(format!("--object-format={object_format}"))
        .arg("--template")
        .arg(&empty_template_dir)
        .arg(&git_dir);
    let output = run_command(init, cancellation, "isolated Git metadata initialization").await?;
    if !output.status.success() {
        return Err(EndpointApplicationError::known_unavailable(
            "git_archive_source_failed",
            command_failure_detail(&output),
        ));
    }

    Ok(ArchiveSource {
        git_dir,
        object_directory,
        empty_attributes_path,
        empty_global_config_path,
    })
}

fn archive_command(source: &ArchiveSource, archive_path: &Path, commit_sha: &str) -> Command {
    let mut command = git_command();
    command
        .env("GIT_DIR", &source.git_dir)
        .env("GIT_OBJECT_DIRECTORY", &source.object_directory)
        .env("GIT_ATTR_NOSYSTEM", "1")
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", &source.empty_global_config_path)
        .env("GIT_NO_LAZY_FETCH", "1")
        .arg("-c")
        .arg(format!(
            "core.attributesFile={}",
            source.empty_attributes_path.display()
        ))
        .arg("-c")
        // Match Git's canonical checkout permissions. Adding group-write bits
        // would change Docker inputs between live and published source trees.
        .arg("tar.umask=0022")
        .arg("-c")
        .arg("tar.tar.gz.command=git archive gzip")
        .arg("archive")
        .arg("--format=tar.gz")
        .arg("-6")
        .arg("-o")
        .arg(archive_path)
        .arg(commit_sha);
    command
}

fn completeness_command(source: &ArchiveSource, commit_sha: &str) -> Command {
    let mut command = git_command();
    command
        .env("GIT_DIR", &source.git_dir)
        .env("GIT_OBJECT_DIRECTORY", &source.object_directory)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_CONFIG_GLOBAL", &source.empty_global_config_path)
        .env("GIT_NO_LAZY_FETCH", "1")
        .arg("rev-list")
        .arg("--quiet")
        .arg("--objects")
        .arg("--missing=error")
        .arg(commit_sha);
    command
}

fn git_command() -> Command {
    let mut command = Command::new("git");
    command
        .env_clear()
        .envs(repository_process_environment())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

async fn run_command(
    mut command: Command,
    cancellation: &CancellationToken,
    operation: &str,
) -> ApplicationResult<Output> {
    check_cancelled(cancellation)?;
    let output = command.output();
    tokio::pin!(output);
    tokio::select! {
        biased;
        _ = cancellation.cancelled() => Err(cancelled()),
        result = &mut output => result.map_err(|error| {
            EndpointApplicationError::known_unavailable(
                "git_start_failed",
                format!("could not run {operation}: {error}"),
            )
        }),
    }
}

async fn create_staging_directory() -> ApplicationResult<PathBuf> {
    let root = std::env::temp_dir().join("athena-exact-revisions");
    tokio::fs::create_dir_all(&root).await.map_err(io_error)?;
    secure_directory(&root).await?;
    let staging_root = root.join(format!("package-{}", Uuid::new_v4().simple()));
    tokio::fs::create_dir(&staging_root)
        .await
        .map_err(io_error)?;
    secure_directory(&staging_root).await?;
    Ok(staging_root)
}

async fn create_private_directory(path: &Path) -> ApplicationResult<()> {
    tokio::fs::create_dir(path).await.map_err(io_error)?;
    secure_directory(path).await
}

#[cfg(unix)]
async fn secure_directory(path: &Path) -> ApplicationResult<()> {
    use std::os::unix::fs::PermissionsExt;

    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .await
        .map_err(io_error)
}

#[cfg(not(unix))]
async fn secure_directory(_path: &Path) -> ApplicationResult<()> {
    Ok(())
}

#[cfg(unix)]
async fn secure_archive(path: &Path) -> ApplicationResult<()> {
    use std::os::unix::fs::PermissionsExt;

    tokio::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .await
        .map_err(io_error)
}

#[cfg(not(unix))]
async fn secure_archive(_path: &Path) -> ApplicationResult<()> {
    Ok(())
}

async fn sha256_file(path: &Path, cancellation: &CancellationToken) -> ApplicationResult<String> {
    let mut file = tokio::fs::File::open(path).await.map_err(io_error)?;
    let mut digest = Sha256::new();
    let mut buffer = vec![0_u8; 1024 * 1024];
    loop {
        let read = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(cancelled()),
            result = file.read(&mut buffer) => result.map_err(io_error)?,
        };
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn extract_archive(
    archive_path: &Path,
    scan_root: &Path,
    cancellation: &CancellationToken,
) -> ApplicationResult<()> {
    check_cancelled(cancellation)?;
    let archive_file = File::open(archive_path).map_err(io_error)?;
    let mut archive = Archive::new(GzDecoder::new(archive_file));
    let entries = archive.entries().map_err(invalid_archive)?;
    let mut paths = BTreeSet::new();
    for entry in entries {
        check_cancelled(cancellation)?;
        let mut entry = entry.map_err(invalid_archive)?;
        let entry_type = entry.header().entry_type();
        // Git records the source commit in a PAX global header. It is archive
        // metadata rather than a repository filesystem entry.
        if entry_type.is_pax_global_extensions() {
            continue;
        }
        if !(entry_type.is_file() || entry_type.is_dir()) {
            return Err(EndpointApplicationError::known_failed_precondition(
                "git_archive_invalid",
                "exact Git archive contains a link or special file",
            ));
        }
        let path = entry.path().map_err(invalid_archive)?;
        let path = safe_archive_path(&path)?;
        if !paths.insert(path) {
            return Err(EndpointApplicationError::known_failed_precondition(
                "git_archive_invalid",
                "exact Git archive contains a duplicate path",
            ));
        }
        if !entry.unpack_in(scan_root).map_err(invalid_archive)? {
            return Err(EndpointApplicationError::known_failed_precondition(
                "git_archive_invalid",
                "exact Git archive entry escaped its staging root",
            ));
        }
    }
    Ok(())
}

fn safe_archive_path(path: &Path) -> ApplicationResult<PathBuf> {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => normalized.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "git_archive_invalid",
                    format!("exact Git archive contains unsafe path {}", path.display()),
                ));
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "git_archive_invalid",
            "exact Git archive contains an empty path",
        ));
    }
    Ok(normalized)
}

fn check_cancelled(cancellation: &CancellationToken) -> ApplicationResult<()> {
    if cancellation.is_cancelled() {
        Err(cancelled())
    } else {
        Ok(())
    }
}

fn cancelled() -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "cancelled",
        "exact revision staging was cancelled",
    )
}

fn io_error(error: std::io::Error) -> EndpointApplicationError {
    EndpointApplicationError::known_unavailable("endpoint_io_failed", error.to_string())
}

fn invalid_archive(error: std::io::Error) -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition("git_archive_invalid", error.to_string())
}

fn command_failure_detail(output: &Output) -> String {
    let stderr = String::from_utf8_lossy(&output.stderr).trim().to_owned();
    if !stderr.is_empty() {
        return stderr;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    if !stdout.is_empty() {
        stdout
    } else {
        format!(
            "Git command failed with status {}",
            output
                .status
                .code()
                .map_or_else(|| "unknown".to_owned(), |code| code.to_string())
        )
    }
}

struct StagingGuard {
    staging_root: Option<PathBuf>,
}

impl StagingGuard {
    fn new(staging_root: PathBuf) -> Self {
        Self {
            staging_root: Some(staging_root),
        }
    }

    fn disarm(&mut self) -> PathBuf {
        self.staging_root
            .take()
            .expect("staging guard can only be disarmed once")
    }
}

impl Drop for StagingGuard {
    fn drop(&mut self) {
        if let Some(staging_root) = self.staging_root.take() {
            remove_staging_directory(&staging_root);
        }
    }
}

fn remove_staging_directory(staging_root: &Path) {
    match std::fs::remove_dir_all(staging_root) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => tracing::warn!(
            staging_root = %staging_root.display(),
            %error,
            "failed to clean exact revision staging directory"
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::{io::Read, process::Command as StdCommand};

    use tempfile::TempDir;

    use super::*;

    struct RepositoryFixture {
        _temp: TempDir,
        worktree: PathBuf,
        commit: String,
    }

    impl RepositoryFixture {
        fn new() -> Self {
            let temp = tempfile::tempdir().expect("temporary repository");
            let worktree = temp.path().join("workspace");
            std::fs::create_dir(&worktree).expect("workspace directory");
            git(&worktree, ["init", "-b", "main"]);
            git(&worktree, ["config", "user.name", "Athena Test"]);
            git(
                &worktree,
                ["config", "user.email", "athena-test@example.com"],
            );
            std::fs::write(worktree.join("README.md"), "committed\n").expect("README");
            std::fs::write(worktree.join("excluded.txt"), "excluded\n").expect("excluded file");
            std::fs::write(worktree.join("info-only.txt"), "repository info\n")
                .expect("repository-info file");
            std::fs::write(worktree.join("external-only.txt"), "external\n")
                .expect("external-attributes file");
            std::fs::write(worktree.join("substitute.txt"), "$Format:%h$\n")
                .expect("substitution file");
            std::fs::write(
                worktree.join(".gitattributes"),
                "excluded.txt export-ignore\nsubstitute.txt export-subst\n",
            )
            .expect("committed attributes");
            git(&worktree, ["add", "."]);
            git(&worktree, ["commit", "-m", "initial"]);
            let commit = git(&worktree, ["rev-parse", "HEAD"]);
            Self {
                _temp: temp,
                worktree,
                commit,
            }
        }
    }

    fn git<I, S>(root: &Path, arguments: I) -> String
    where
        I: IntoIterator<Item = S>,
        S: AsRef<std::ffi::OsStr>,
    {
        let output = StdCommand::new("git")
            .arg("-C")
            .arg(root)
            .args(arguments)
            .output()
            .expect("run Git");
        assert!(
            output.status.success(),
            "Git failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .expect("Git output")
            .trim()
            .to_owned()
    }

    #[tokio::test]
    async fn one_deterministic_archive_supplies_the_exact_scan_tree() {
        let fixture = RepositoryFixture::new();
        let external_attributes = fixture._temp.path().join("external-attributes");
        std::fs::write(&external_attributes, "external-only.txt export-ignore\n")
            .expect("external attributes");
        std::fs::write(
            fixture.worktree.join(".git/info/attributes"),
            "info-only.txt export-ignore\n",
        )
        .expect("repository info attributes");
        git(
            &fixture.worktree,
            [
                "config",
                "core.attributesFile",
                external_attributes.to_str().expect("UTF-8 path"),
            ],
        );
        git(&fixture.worktree, ["config", "tar.umask", "0077"]);
        git(&fixture.worktree, ["config", "tar.tar.gz.command", "false"]);
        std::fs::write(fixture.worktree.join("README.md"), "uncommitted\n").expect("dirty README");

        let first = stage_exact_revision(
            &fixture.worktree,
            &fixture.commit,
            &CancellationToken::new(),
        )
        .await
        .expect("first stage");
        let second = stage_exact_revision(
            &fixture.worktree,
            &fixture.commit,
            &CancellationToken::new(),
        )
        .await
        .expect("second stage");

        assert_eq!(first.commit_sha, fixture.commit);
        assert_eq!(first.content_hash, second.content_hash);
        assert_eq!(first.size_bytes, second.size_bytes);
        assert_eq!(
            std::fs::read_to_string(first.scan_root.join("README.md")).expect("staged README"),
            "committed\n"
        );
        assert!(first.scan_root.join(".gitattributes").is_file());
        assert!(!first.scan_root.join("excluded.txt").exists());
        assert!(first.scan_root.join("info-only.txt").is_file());
        assert!(first.scan_root.join("external-only.txt").is_file());
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(first.scan_root.join("README.md"))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o644,
                "publication must preserve canonical Git file permissions"
            );
        }
        assert_ne!(
            std::fs::read_to_string(first.scan_root.join("substitute.txt"))
                .expect("substituted file"),
            "$Format:%h$\n"
        );
        assert_eq!(
            std::fs::metadata(&first.archive_path)
                .expect("archive metadata")
                .len(),
            first.size_bytes
        );
        assert_eq!(
            sha256_sync(&first.archive_path).expect("archive hash"),
            first.content_hash
        );

        let first_root = first.staging_root.clone();
        drop(first);
        assert!(!first_root.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn tracked_links_are_rejected_and_staging_is_cleaned() {
        let fixture = RepositoryFixture::new();
        std::os::unix::fs::symlink("README.md", fixture.worktree.join("README.link"))
            .expect("tracked link");
        git(&fixture.worktree, ["add", "README.link"]);
        git(&fixture.worktree, ["commit", "-m", "tracked link"]);
        let linked_commit = git(&fixture.worktree, ["rev-parse", "HEAD"]);

        let error =
            stage_exact_revision(&fixture.worktree, &linked_commit, &CancellationToken::new())
                .await
                .expect_err("tracked links must not be materialized");
        assert_eq!(error.code, "git_archive_invalid");
    }

    #[tokio::test]
    async fn cancellation_and_unavailable_objects_have_stable_failures() {
        let fixture = RepositoryFixture::new();
        let cancellation = CancellationToken::new();
        cancellation.cancel();
        let cancelled = stage_exact_revision(&fixture.worktree, &fixture.commit, &cancellation)
            .await
            .expect_err("pre-cancelled staging");
        assert_eq!(cancelled.code, "cancelled");

        let missing = stage_exact_revision(
            &fixture.worktree,
            &"f".repeat(40),
            &CancellationToken::new(),
        )
        .await
        .expect_err("missing object");
        assert_eq!(missing.code, "exact_revision_objects_unavailable");
    }

    fn sha256_sync(path: &Path) -> std::io::Result<String> {
        let mut file = File::open(path)?;
        let mut digest = Sha256::new();
        let mut buffer = [0_u8; 64 * 1024];
        loop {
            let count = file.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
        }
        Ok(format!("{:x}", digest.finalize()))
    }
}
