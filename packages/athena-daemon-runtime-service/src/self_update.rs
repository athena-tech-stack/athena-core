//! Signed, foreground-preserving updates for managed Athena installations.
//!
//! The initial public installer establishes the release trust root and one
//! versioned executable slot. Before an endpoint starts work, that installed
//! executable asks its selected server for the current endpoint release,
//! delegates verification and atomic activation to the installer embedded in
//! this trusted binary, and then replaces itself with the activated binary.

use std::{
    collections::BTreeSet,
    env,
    ffi::OsStr,
    io,
    os::unix::process::CommandExt,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use reqwest::redirect::Policy;
use semver::Version;
use serde::Deserialize;
use tokio::io::AsyncWriteExt;
use url::Url;

const ENDPOINT_RELEASE_ROUTE: &str = "/health/endpoint-release";
const EMBEDDED_INSTALLER: &str = include_str!("../../../scripts/install.sh");
const RELEASE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const RELEASE_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, thiserror::Error)]
enum SelfUpdateError {
    #[error("could not inspect the managed installation: {0}")]
    Installation(#[source] io::Error),
    #[error("endpoint release request failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("endpoint release descriptor is invalid: {0}")]
    Contract(String),
    #[error("could not start the embedded signed installer: {0}")]
    InstallerIo(#[source] io::Error),
    #[error("the embedded signed installer exited with {0}")]
    InstallerExit(String),
    #[error("could not start the activated Athena binary: {0}")]
    Reexec(#[source] io::Error),
}

#[derive(Debug, Clone, Deserialize)]
struct EndpointRelease {
    version: String,
    release_base_url: String,
    release_manifest_url: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct UpdateTarget {
    version: Version,
    release_base_url: String,
}

impl EndpointRelease {
    fn newer_than(self, current: &Version) -> Result<Option<UpdateTarget>, SelfUpdateError> {
        let version = Version::parse(self.version.trim()).map_err(|error| {
            SelfUpdateError::Contract(format!(
                "version is not canonical semantic version: {error}"
            ))
        })?;
        if version <= *current {
            return Ok(None);
        }

        let release_base_url = canonical_release_base_url(&self.release_base_url)?;
        let expected_manifest = format!(
            "{}/{}/release.json",
            release_base_url.trim_end_matches('/'),
            version
        );
        if self.release_manifest_url != expected_manifest {
            return Err(SelfUpdateError::Contract(
                "release_manifest_url does not identify the advertised version".to_owned(),
            ));
        }
        Ok(Some(UpdateTarget {
            version,
            release_base_url,
        }))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ManagedInstall {
    versions_root: PathBuf,
    link_path: PathBuf,
    trust_file: PathBuf,
}

impl ManagedInstall {
    fn discover() -> Result<Option<Self>, SelfUpdateError> {
        let current_exe = env::current_exe().map_err(SelfUpdateError::Installation)?;
        let Some(home) = env::var_os("HOME").filter(|home| !home.is_empty()) else {
            return Ok(None);
        };
        let path = env::var_os("PATH");
        let invocation = env::args_os().next();
        discover_managed_install(
            &current_exe,
            invocation.as_deref(),
            path.as_deref(),
            Path::new(&home),
            env!("CARGO_PKG_VERSION"),
            platform_key(),
        )
        .map_err(SelfUpdateError::Installation)
    }
}

/// Check for an update only at the safe boundary before endpoint enrollment.
/// An unavailable release surface never turns an otherwise protocol-compatible
/// installed binary into a startup failure.
pub(crate) async fn before_endpoint_start(server: &str) {
    let result = update_before_endpoint_start(server).await;
    if let Err(error) = result {
        eprintln!("warning: Athena startup update did not complete: {error}");
    }
}

async fn update_before_endpoint_start(server: &str) -> Result<(), SelfUpdateError> {
    let Some(install) = ManagedInstall::discover()? else {
        return Ok(());
    };
    let current = Version::parse(env!("CARGO_PKG_VERSION")).map_err(|error| {
        SelfUpdateError::Contract(format!("compiled version is not semantic version: {error}"))
    })?;
    let release = fetch_endpoint_release(server).await?;
    let Some(target) = release.newer_than(&current)? else {
        return Ok(());
    };

    println!("Updating Athena {current} -> {}", target.version);
    install.activate(&target).await?;
    println!("Starting Athena {}", target.version);
    install.reexec()?;
    Ok(())
}

async fn fetch_endpoint_release(server: &str) -> Result<EndpointRelease, SelfUpdateError> {
    let client = reqwest::Client::builder()
        .connect_timeout(RELEASE_CONNECT_TIMEOUT)
        .timeout(RELEASE_REQUEST_TIMEOUT)
        .redirect(Policy::none())
        .build()?;
    let url = format!("{}{ENDPOINT_RELEASE_ROUTE}", server.trim_end_matches('/'));
    Ok(client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?)
}

impl ManagedInstall {
    async fn activate(&self, target: &UpdateTarget) -> Result<(), SelfUpdateError> {
        let mut child = tokio::process::Command::new("/bin/bash")
            .arg("-s")
            .arg("--")
            .arg(format!("--version={}", target.version))
            .stdin(Stdio::piped())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("ATHENA_RELEASE_BASE_URL", &target.release_base_url)
            .env("ATHENA_RELEASE_ALLOWED_SIGNERS_FILE", &self.trust_file)
            .env("ATHENA_VERSIONS_ROOT", &self.versions_root)
            .env("ATHENA_LINK_PATH", &self.link_path)
            .env_remove("ATHENA_DOWNLOAD_URL")
            .env_remove("ATHENA_INSTALL_DIR")
            .env_remove("ATHENA_VERSION")
            .env_remove("ATHENA_RELEASE_ALLOWED_SIGNER")
            .env_remove("ATHENA_ALLOW_DEVELOPMENT_RELEASES")
            .kill_on_drop(true)
            .spawn()
            .map_err(SelfUpdateError::InstallerIo)?;
        let mut stdin = child.stdin.take().ok_or_else(|| {
            SelfUpdateError::InstallerIo(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "installer stdin was not available",
            ))
        })?;
        stdin
            .write_all(EMBEDDED_INSTALLER.as_bytes())
            .await
            .map_err(SelfUpdateError::InstallerIo)?;
        stdin
            .shutdown()
            .await
            .map_err(SelfUpdateError::InstallerIo)?;
        drop(stdin);
        let status = child.wait().await.map_err(SelfUpdateError::InstallerIo)?;
        if !status.success() {
            return Err(SelfUpdateError::InstallerExit(status.code().map_or_else(
                || "without an exit code".to_owned(),
                |code| code.to_string(),
            )));
        }
        Ok(())
    }

    fn reexec(&self) -> Result<(), SelfUpdateError> {
        use std::io::Write as _;

        let _ = io::stdout().flush();
        let _ = io::stderr().flush();
        let error = std::process::Command::new(&self.link_path)
            .args(env::args_os().skip(1))
            .exec();
        Err(SelfUpdateError::Reexec(error))
    }
}

fn canonical_release_base_url(raw: &str) -> Result<String, SelfUpdateError> {
    let trimmed = raw.trim().trim_end_matches('/');
    let url = Url::parse(trimmed)
        .map_err(|error| SelfUpdateError::Contract(format!("release_base_url: {error}")))?;
    let loopback_http =
        url.scheme() == "http" && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "::1"));
    if !(url.scheme() == "https" || loopback_http)
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(SelfUpdateError::Contract(
            "release_base_url must be HTTPS (or loopback HTTP) without credentials, query, or fragment"
                .to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

fn discover_managed_install(
    current_exe: &Path,
    invocation: Option<&OsStr>,
    path: Option<&OsStr>,
    home: &Path,
    version: &str,
    platform: Option<&str>,
) -> io::Result<Option<ManagedInstall>> {
    let Some(platform) = platform else {
        return Ok(None);
    };
    let home = home.canonicalize()?;
    let current_exe = current_exe.canonicalize()?;
    let Some(platform_dir) = current_exe.parent() else {
        return Ok(None);
    };
    let Some(version_dir) = platform_dir.parent() else {
        return Ok(None);
    };
    let Some(versions_root) = version_dir.parent() else {
        return Ok(None);
    };
    if current_exe.file_name() != Some(OsStr::new("athena"))
        || platform_dir.file_name() != Some(OsStr::new(platform))
        || version_dir.file_name() != Some(OsStr::new(version))
        || versions_root != home.join(".athena/versions")
    {
        return Ok(None);
    }

    let trust_file = home.join(".athena/release-trust/allowed_signers");
    let Ok(trust_metadata) = trust_file.symlink_metadata() else {
        return Ok(None);
    };
    if !trust_metadata.file_type().is_file() || trust_metadata.file_type().is_symlink() {
        return Ok(None);
    }

    let Some(link_path) = find_invocation_link(
        &current_exe,
        invocation,
        path,
        &home.join(".local/bin/athena"),
    )?
    else {
        return Ok(None);
    };
    Ok(Some(ManagedInstall {
        versions_root: versions_root.to_owned(),
        link_path,
        trust_file,
    }))
}

fn find_invocation_link(
    current_exe: &Path,
    invocation: Option<&OsStr>,
    path: Option<&OsStr>,
    default_link: &Path,
) -> io::Result<Option<PathBuf>> {
    let mut candidates = Vec::new();
    if let Some(invocation) = invocation.filter(|value| !value.is_empty()) {
        let invocation = PathBuf::from(invocation);
        if invocation.components().count() > 1 || invocation.is_absolute() {
            candidates.push(if invocation.is_absolute() {
                invocation
            } else {
                env::current_dir()?.join(invocation)
            });
        } else if let Some(path) = path {
            for directory in env::split_paths(path) {
                candidates.push(directory.join(&invocation));
            }
        }
    }
    candidates.push(default_link.to_owned());

    let mut seen = BTreeSet::new();
    for candidate in candidates {
        let candidate = if candidate.is_absolute() {
            candidate
        } else {
            env::current_dir()?.join(candidate)
        };
        if !seen.insert(candidate.clone()) {
            continue;
        }
        let Ok(metadata) = candidate.symlink_metadata() else {
            continue;
        };
        if !metadata.file_type().is_symlink() {
            continue;
        }
        if candidate.canonicalize().ok().as_deref() == Some(current_exe) {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

fn platform_key() -> Option<&'static str> {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        return Some("darwin-arm64");
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        return Some("linux-x64");
    }
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        return Some("linux-arm64");
    }
    #[allow(unreachable_code)]
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        os::unix::fs::{symlink, PermissionsExt},
    };
    use tokio::{io::AsyncReadExt, net::TcpListener};

    #[tokio::test]
    async fn startup_update_loads_the_selected_servers_release_descriptor() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let read = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..read]);
            assert!(request.starts_with("GET /health/endpoint-release HTTP/1.1\r\n"));
            let body = format!(
                "{{\"version\":\"1.3.0\",\"release_base_url\":\"http://{address}/releases\",\"release_manifest_url\":\"http://{address}/releases/1.3.0/release.json\"}}"
            );
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(response.as_bytes()).await.unwrap();
        });

        let release = fetch_endpoint_release(&format!("http://{address}"))
            .await
            .unwrap();
        assert_eq!(release.version, "1.3.0");
        assert_eq!(
            release.release_base_url,
            format!("http://{address}/releases")
        );
        server.await.unwrap();
    }

    #[test]
    fn release_descriptor_selects_only_a_newer_signed_target() {
        let release = EndpointRelease {
            version: "1.3.0".to_owned(),
            release_base_url: "https://releases.example.test/releases/".to_owned(),
            release_manifest_url: "https://releases.example.test/releases/1.3.0/release.json"
                .to_owned(),
        };
        assert_eq!(
            release
                .newer_than(&Version::parse("1.2.0").unwrap())
                .unwrap(),
            Some(UpdateTarget {
                version: Version::parse("1.3.0").unwrap(),
                release_base_url: "https://releases.example.test/releases".to_owned(),
            })
        );

        let current = EndpointRelease {
            version: "1.2.0".to_owned(),
            release_base_url: "https://releases.example.test/releases".to_owned(),
            release_manifest_url: "https://releases.example.test/releases/1.2.0/release.json"
                .to_owned(),
        };
        assert!(current
            .newer_than(&Version::parse("1.2.0").unwrap())
            .unwrap()
            .is_none());

        let rollback = EndpointRelease {
            version: "1.1.0".to_owned(),
            release_base_url: "https://releases.example.test/releases".to_owned(),
            release_manifest_url: "https://releases.example.test/releases/1.1.0/release.json"
                .to_owned(),
        };
        assert!(rollback
            .newer_than(&Version::parse("1.2.0").unwrap())
            .unwrap()
            .is_none());
    }

    #[test]
    fn release_descriptor_rejects_a_manifest_for_another_version() {
        let release = EndpointRelease {
            version: "1.3.0".to_owned(),
            release_base_url: "https://releases.example.test/releases".to_owned(),
            release_manifest_url: "https://releases.example.test/releases/9.9.9/release.json"
                .to_owned(),
        };
        assert!(release
            .newer_than(&Version::parse("1.2.0").unwrap())
            .is_err());
    }

    #[test]
    fn managed_install_requires_the_versioned_slot_symlink_and_trust_root() {
        let directory = tempfile::tempdir().unwrap();
        let home = directory.path().join("home");
        fs::create_dir_all(&home).unwrap();
        let home = home.canonicalize().unwrap();
        let versions_root = home.join(".athena/versions");
        let executable = versions_root.join("1.2.0/linux-x64/athena");
        fs::create_dir_all(executable.parent().unwrap()).unwrap();
        fs::write(&executable, b"fixture").unwrap();
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o755)).unwrap();
        let trust = home.join(".athena/release-trust/allowed_signers");
        fs::create_dir_all(trust.parent().unwrap()).unwrap();
        fs::write(&trust, b"athena-release ssh-ed25519 fixture\n").unwrap();
        let link = home.join(".local/bin/athena");
        fs::create_dir_all(link.parent().unwrap()).unwrap();
        symlink(&executable, &link).unwrap();

        let install = discover_managed_install(
            &executable,
            Some(link.as_os_str()),
            None,
            &home,
            "1.2.0",
            Some("linux-x64"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(install.versions_root, versions_root);
        assert_eq!(install.link_path, link);
        assert_eq!(install.trust_file, trust);
    }

    #[test]
    fn an_unmanaged_binary_never_checks_for_updates() {
        let directory = tempfile::tempdir().unwrap();
        let executable = directory.path().join("athena");
        fs::write(&executable, b"fixture").unwrap();
        assert!(discover_managed_install(
            &executable,
            Some(executable.as_os_str()),
            None,
            directory.path(),
            "1.2.0",
            Some("linux-x64"),
        )
        .unwrap()
        .is_none());
    }
}
