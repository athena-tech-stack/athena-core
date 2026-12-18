//! Shared per-daemon Python REPL environment (`~/.athena/repl-venv`).
//!
//! Never creates a venv per branch worktree. Uses `uv --no-config` with a
//! `.bootstrap.lock` file and `.bootstrap-version` hash cache so repeated calls
//! are a ~1ms no-op and upgrades happen once per daemon release. Hard-fails
//! with install guidance if `uv` is missing (no `python3 -m venv` fallback).

use std::{
    fs::{self, OpenOptions},
    path::{Path, PathBuf},
    process::Stdio,
    sync::OnceLock,
};

use fs2::FileExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    io::AsyncReadExt,
    process::Command,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::endpoint_runtime::EndpointApplicationError;

pub const REPL_PYTHON_VERSION: &str = "3.11";
const BOOTSTRAP_SCHEMA_VERSION: u32 = 3;
const BOOTSTRAP_LOCK_FILE: &str = ".bootstrap.lock";
const BOOTSTRAP_VERSION_FILE: &str = ".bootstrap-version";
const UV_INSTALL_HINT: &str = "curl -LsSf https://astral.sh/uv/install.sh | sh";

/// Lightweight baseline packages installed into `~/.athena/repl-venv`.
/// Heavy/project-specific deps (PyTorch/CUDA, etc.) remain in repo envs via `exec_command`.
pub const DEFAULT_REPL_PACKAGES: &[&str] = &[
    "buildathena-sdk",
    "pyarrow",
    "numpy",
    "pandas",
    "pydantic",
    "httpx",
    "requests",
    "pyyaml",
    "tomli",
    "python-dotenv",
    "beautifulsoup4",
    "lxml",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BootstrapVersionRecord {
    schema: u32,
    python_version: String,
    daemon_version: String,
    packages_hash: String,
}

#[derive(Debug, Deserialize)]
struct AthenaYamlReplSection {
    repl: Option<AthenaYamlReplConfig>,
}

#[derive(Debug, Deserialize)]
struct AthenaYamlReplConfig {
    python: Option<AthenaYamlPythonReplConfig>,
}

#[derive(Debug, Deserialize)]
struct AthenaYamlPythonReplConfig {
    interpreter: Option<String>,
}

static BOOTSTRAP_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();

fn bootstrap_mutex() -> &'static Mutex<()> {
    BOOTSTRAP_MUTEX.get_or_init(|| Mutex::new(()))
}

fn packages_hash() -> String {
    let mut hasher = Sha256::new();
    hasher.update(REPL_PYTHON_VERSION.as_bytes());
    hasher.update(b"\n");
    for pkg in DEFAULT_REPL_PACKAGES {
        hasher.update(pkg.as_bytes());
        hasher.update(b"\n");
    }
    format!("{:x}", hasher.finalize())
}

fn expected_version_record() -> BootstrapVersionRecord {
    BootstrapVersionRecord {
        schema: BOOTSTRAP_SCHEMA_VERSION,
        python_version: REPL_PYTHON_VERSION.to_owned(),
        daemon_version: env!("CARGO_PKG_VERSION").to_owned(),
        packages_hash: packages_hash(),
    }
}

pub fn default_repl_venv_dir() -> Result<PathBuf, EndpointApplicationError> {
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
        .ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "repl_home_unavailable",
                "HOME directory is not set; cannot locate ~/.athena/repl-venv",
            )
        })?;
    Ok(home.join(".athena").join("repl-venv"))
}

pub fn venv_python_path(venv_dir: &Path) -> PathBuf {
    if cfg!(windows) {
        venv_dir.join("Scripts").join("python.exe")
    } else {
        venv_dir.join("bin").join("python")
    }
}

/// Optional `repl.python.interpreter` override from `<worktree>/athena.yaml`.
pub fn read_repo_repl_interpreter_override(
    worktree_path: &Path,
) -> Result<Option<PathBuf>, EndpointApplicationError> {
    let path = worktree_path.join("athena.yaml");
    let metadata = match fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(EndpointApplicationError::known_failed_precondition(
                "repl_config_invalid",
                format!("failed to inspect '{}': {error}", path.display()),
            ));
        }
    };
    if metadata.file_type().is_symlink() {
        return Err(EndpointApplicationError::known_failed_precondition(
            "repl_config_invalid",
            format!("'{}' must not be a symlink", path.display()),
        ));
    }
    let contents = fs::read_to_string(&path).map_err(|error| {
        EndpointApplicationError::known_failed_precondition(
            "repl_config_invalid",
            format!("failed to read '{}': {error}", path.display()),
        )
    })?;
    let parsed = serde_yaml::from_str::<AthenaYamlReplSection>(&contents).map_err(|error| {
        EndpointApplicationError::known_failed_precondition(
            "repl_config_invalid",
            format!(
                "malformed REPL configuration in '{}': {error}",
                path.display()
            ),
        )
    })?;
    if let Some(raw) = parsed
        .repl
        .and_then(|repl| repl.python)
        .and_then(|python| python.interpreter)
    {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(EndpointApplicationError::known_failed_precondition(
                "repl_config_invalid",
                format!(
                    "repl.python.interpreter in '{}' must be a non-empty path",
                    path.display()
                ),
            ));
        }
        let interpreter = PathBuf::from(trimmed);
        return Ok(Some(if interpreter.is_absolute() {
            interpreter
        } else {
            worktree_path.join(interpreter)
        }));
    }
    Ok(None)
}

fn is_executable(path: &Path) -> bool {
    if !path.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path)
            .map(|meta| meta.permissions().mode() & 0o111 != 0)
            .unwrap_or(false)
    }
    #[cfg(not(unix))]
    {
        true
    }
}

pub fn find_uv_executable() -> Result<PathBuf, EndpointApplicationError> {
    let uv_name = if cfg!(windows) { "uv.exe" } else { "uv" };
    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(uv_name);
            if is_executable(&candidate) {
                return Ok(candidate);
            }
        }
    }
    if let Some(home) = std::env::var_os("HOME").map(PathBuf::from) {
        let local_uv = home.join(".local").join("bin").join(uv_name);
        if is_executable(&local_uv) {
            return Ok(local_uv);
        }
    }
    Err(EndpointApplicationError::known_failed_precondition(
        "uv_not_found",
        format!(
            "uv is required to bootstrap the Athena Python REPL (~/.athena/repl-venv). \
             Install uv: {UV_INSTALL_HINT}"
        ),
    ))
}

fn is_venv_current(venv_dir: &Path, expected: &BootstrapVersionRecord) -> bool {
    let python = venv_python_path(venv_dir);
    if !is_executable(&python) {
        return false;
    }
    let version_path = venv_dir.join(BOOTSTRAP_VERSION_FILE);
    let Ok(raw) = fs::read_to_string(&version_path) else {
        return false;
    };
    serde_json::from_str::<BootstrapVersionRecord>(&raw)
        .map(|stored| stored == *expected)
        .unwrap_or(false)
}

/// Resolve the Python executable for `athena_python`:
/// 1. `repl.python.interpreter` in `<worktree>/athena.yaml` if configured.
/// 2. Otherwise the shared daemon venv (`~/.athena/repl-venv`), lazily
///    bootstrapped via `uv --no-config` behind mutex + `.bootstrap.lock`.
pub async fn resolve_repl_interpreter(
    worktree_path: &Path,
    venv_dir_override: Option<&Path>,
    cancellation: &CancellationToken,
) -> Result<PathBuf, EndpointApplicationError> {
    if let Some(override_path) = read_repo_repl_interpreter_override(worktree_path)? {
        if !is_executable(&override_path) {
            return Err(EndpointApplicationError::known_failed_precondition(
                "repl_interpreter_missing",
                format!(
                    "configured repl.python.interpreter '{}' does not exist or is not executable",
                    override_path.display()
                ),
            ));
        }
        return Ok(override_path);
    }

    let venv_dir = match venv_dir_override {
        Some(dir) => dir.to_path_buf(),
        None => default_repl_venv_dir()?,
    };
    let expected = expected_version_record();
    if is_venv_current(&venv_dir, &expected) {
        return Ok(venv_python_path(&venv_dir));
    }

    let budget = BootstrapBudget {
        cancellation,
        deadline: Instant::now() + athena_proto::transport::REPL_PROVISION_TIMEOUT,
    };
    let _guard = tokio::select! {
        biased;
        error = budget.stopped() => return Err(error),
        guard = bootstrap_mutex().lock() => guard,
    };
    // Double-check after acquiring the in-process lock.
    if is_venv_current(&venv_dir, &expected) {
        return Ok(venv_python_path(&venv_dir));
    }

    let uv = find_uv_executable()?;
    bootstrap_venv(&uv, &venv_dir, &expected, &budget).await?;
    Ok(venv_python_path(&venv_dir))
}

struct BootstrapBudget<'a> {
    cancellation: &'a CancellationToken,
    deadline: Instant,
}

impl BootstrapBudget<'_> {
    async fn stopped(&self) -> EndpointApplicationError {
        tokio::select! {
            _ = self.cancellation.cancelled() => EndpointApplicationError::known_failed_precondition(
                "cancelled", "Python environment provisioning cancelled"),
            _ = tokio::time::sleep_until(self.deadline) => EndpointApplicationError::known_failed_precondition(
                "repl_bootstrap_timeout", "Python environment provisioning timed out"),
        }
    }

    async fn run(
        &self,
        cmd: &mut Command,
        code: &'static str,
    ) -> Result<(), EndpointApplicationError> {
        let failed = |err: std::io::Error| {
            EndpointApplicationError::known_failed_precondition(code, err.to_string())
        };
        #[cfg(unix)]
        cmd.process_group(0);
        let mut child = cmd
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(failed)?;
        let stderr = child.stderr.take().expect("piped stderr");
        let mut diagnostic = Vec::new();
        const MAX_STDERR_BYTES: u64 = 64 * 1024;
        let result = tokio::select! {
            biased;
            error = self.stopped() => Err(error),
            result = async {
                stderr.take(MAX_STDERR_BYTES).read_to_end(&mut diagnostic).await?;
                child.wait().await
            } => result.map_err(failed),
        };
        match result {
            Ok(status) if status.success() => Ok(()),
            Ok(status) => Err(EndpointApplicationError::known_failed_precondition(
                code,
                format!(
                    "Python environment command failed ({status}): {}",
                    String::from_utf8_lossy(&diagnostic).trim()
                ),
            )),
            Err(err) => {
                if let Some(pid) = child.id() {
                    super::supervisor::kill_process_group(pid);
                }
                let _ = child.kill().await;
                let _ = child.wait().await;
                Err(err)
            }
        }
    }
}

async fn bootstrap_venv(
    uv: &Path,
    venv_dir: &Path,
    expected: &BootstrapVersionRecord,
    budget: &BootstrapBudget<'_>,
) -> Result<(), EndpointApplicationError> {
    let parent = venv_dir.parent().ok_or_else(|| {
        EndpointApplicationError::known_internal(
            "repl_venv_invalid_path",
            "REPL venv path has no parent directory",
        )
    })?;
    fs::create_dir_all(parent).map_err(|error| {
        EndpointApplicationError::known_internal(
            "repl_venv_mkdir_failed",
            format!("failed to create {}: {error}", parent.display()),
        )
    })?;

    let lock_path = parent.join(BOOTSTRAP_LOCK_FILE);
    let lock_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(&lock_path)
        .map_err(|error| {
            EndpointApplicationError::known_internal(
                "repl_bootstrap_lock_failed",
                format!("failed to open {}: {error}", lock_path.display()),
            )
        })?;
    loop {
        match lock_file.try_lock_exclusive() {
            Ok(()) => break,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => tokio::select! {
                error = budget.stopped() => return Err(error),
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            },
            Err(error) => {
                return Err(EndpointApplicationError::known_internal(
                    "repl_bootstrap_lock_failed",
                    format!("failed to lock {}: {error}", lock_path.display()),
                ))
            }
        }
    }
    if is_venv_current(venv_dir, expected) {
        return Ok(());
    }
    budget
        .run(
            Command::new(uv)
                .args([
                    "--no-config",
                    "venv",
                    "--python",
                    REPL_PYTHON_VERSION,
                    "--allow-existing",
                ])
                .arg(venv_dir),
            "repl_venv_create_failed",
        )
        .await?;
    let python = venv_python_path(venv_dir);
    budget
        .run(
            Command::new(uv)
                .args(["--no-config", "pip", "install", "--python"])
                .arg(&python)
                .arg("--upgrade")
                .args(DEFAULT_REPL_PACKAGES),
            "repl_venv_install_failed",
        )
        .await?;
    budget.run(Command::new(&python)
        .args(["-I", "-c", "from athena import AthenaClient; from athena.session_resources import collect_cell_receipts"]),
        "repl_sdk_incompatible").await?;

    let version_json = serde_json::to_string_pretty(expected).map_err(|error| {
        EndpointApplicationError::known_internal(
            "repl_version_serialize_failed",
            format!("failed to serialize bootstrap version: {error}"),
        )
    })?;
    let tmp_version = venv_dir.join(".bootstrap-version.tmp");
    let final_version = venv_dir.join(BOOTSTRAP_VERSION_FILE);
    fs::write(&tmp_version, version_json).map_err(|error| {
        EndpointApplicationError::known_internal(
            "repl_version_write_failed",
            format!("failed to write bootstrap version: {error}"),
        )
    })?;
    fs::rename(&tmp_version, &final_version).map_err(|error| {
        EndpointApplicationError::known_internal(
            "repl_version_write_failed",
            format!("failed to commit bootstrap version: {error}"),
        )
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn held_bootstrap_lock_is_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let lock = fs::File::create(dir.path().join(BOOTSTRAP_LOCK_FILE)).unwrap();
        lock.lock_exclusive().unwrap();
        let cancel = CancellationToken::new();
        let budget = BootstrapBudget {
            cancellation: &cancel,
            deadline: Instant::now() + Duration::from_millis(50),
        };
        let result = bootstrap_venv(
            Path::new("unused"),
            &dir.path().join("venv"),
            &expected_version_record(),
            &budget,
        )
        .await;
        assert!(result.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stalled_bootstrap_child_is_reaped_on_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let pid = dir.path().join("pid");
        let cancel = CancellationToken::new();
        let budget = BootstrapBudget {
            cancellation: &cancel,
            deadline: Instant::now() + Duration::from_secs(5),
        };
        let mut cmd = Command::new("sh");
        cmd.current_dir(dir.path())
            .args(["-c", "echo $$ > pid; exec sleep 60"]);
        let (result, ()) = tokio::join!(budget.run(&mut cmd, "test"), async {
            while !pid.exists() && Instant::now() < budget.deadline {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel.cancel();
        });
        assert!(result.is_err());
        let child: i32 = fs::read_to_string(pid).unwrap().trim().parse().unwrap();
        // SAFETY: signal zero checks for process existence without delivering a signal.
        assert_eq!(unsafe { libc::kill(child, 0) }, -1);
    }

    #[test]
    fn reads_optional_repo_repl_interpreter_override() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            read_repo_repl_interpreter_override(dir.path()).unwrap(),
            None
        );

        fs::write(dir.path().join("athena.yaml"), "name: demo\n").unwrap();
        assert_eq!(
            read_repo_repl_interpreter_override(dir.path()).unwrap(),
            None
        );

        fs::write(
            dir.path().join("athena.yaml"),
            "repl:\n  python:\n    interpreter: .venv/bin/python\n",
        )
        .unwrap();
        assert_eq!(
            read_repo_repl_interpreter_override(dir.path()).unwrap(),
            Some(dir.path().join(".venv/bin/python"))
        );

        fs::write(
            dir.path().join("athena.yaml"),
            "repl:\n  python:\n    interpreter: /opt/shared/bin/python\n",
        )
        .unwrap();
        assert_eq!(
            read_repo_repl_interpreter_override(dir.path()).unwrap(),
            Some(PathBuf::from("/opt/shared/bin/python"))
        );
    }

    #[test]
    fn rejects_malformed_or_unreadable_repo_repl_interpreter_override() {
        let dir = tempfile::tempdir().unwrap();

        fs::write(
            dir.path().join("athena.yaml"),
            "repl:\n  python:\n    interpreter:\n      - /opt/shared/bin/python\n",
        )
        .unwrap();
        let err = read_repo_repl_interpreter_override(dir.path()).unwrap_err();
        assert!(err.message.contains("malformed REPL configuration"));

        fs::write(
            dir.path().join("athena.yaml"),
            "repl:\n  python:\n    interpreter: \"   \"\n",
        )
        .unwrap();
        let err = read_repo_repl_interpreter_override(dir.path()).unwrap_err();
        assert!(err.message.contains("non-empty path"));

        fs::remove_file(dir.path().join("athena.yaml")).unwrap();
        fs::create_dir(dir.path().join("athena.yaml")).unwrap();
        let err = read_repo_repl_interpreter_override(dir.path()).unwrap_err();
        assert!(err.message.contains("failed to read"));
    }

    #[test]
    fn bootstrap_version_cache_detects_currency_and_drift() {
        let dir = tempfile::tempdir().unwrap();
        let venv = dir.path().join("repl-venv");
        let python = venv_python_path(&venv);
        fs::create_dir_all(python.parent().unwrap()).unwrap();
        fs::write(&python, "#!/bin/sh\nexit 0\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&python, fs::Permissions::from_mode(0o755)).unwrap();
        }

        let expected = expected_version_record();
        assert!(!is_venv_current(&venv, &expected));

        fs::write(
            venv.join(BOOTSTRAP_VERSION_FILE),
            serde_json::to_string(&expected).unwrap(),
        )
        .unwrap();
        assert!(is_venv_current(&venv, &expected));

        let mut drifted = expected.clone();
        drifted.packages_hash = "different".to_owned();
        assert!(!is_venv_current(&venv, &drifted));
    }
}
