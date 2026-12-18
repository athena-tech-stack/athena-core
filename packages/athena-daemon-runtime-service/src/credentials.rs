//! Private on-disk credentials for the Rust `athena` CLI.
//!
//! Tokens deliberately live outside the endpoint journal so crash recovery
//! metadata can never become a second credential store.

use std::{
    collections::BTreeMap,
    env,
    ffi::OsString,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use url::Url;

const DEFAULT_SERVER_URL: &str = "https://buildathena.dev";

#[derive(Debug, thiserror::Error)]
pub enum CredentialError {
    #[error("cannot resolve the Athena state directory")]
    MissingHome,
    #[error("invalid Athena server URL: {0}")]
    InvalidServer(String),
    #[error("credential storage failed: {0}")]
    Io(#[from] io::Error),
    #[error("credential data is invalid: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserCredential {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub email: Option<String>,
}

impl std::fmt::Debug for UserCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("UserCredential")
            .field("access_token", &"<redacted>")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "<redacted>"),
            )
            .field("email", &self.email)
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EndpointCredential {
    pub server_url: String,
    pub access_token: String,
    pub refresh_token: String,
}

impl std::fmt::Debug for EndpointCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EndpointCredential")
            .field("server_url", &self.server_url)
            .field("access_token", &"<redacted>")
            .field("refresh_token", &"<redacted>")
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct CredentialStore {
    default_server: Option<String>,
    servers: BTreeMap<String, UserCredential>,
}

impl Default for CredentialStore {
    fn default() -> Self {
        Self {
            default_server: None,
            servers: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CredentialPaths {
    root: PathBuf,
}

impl CredentialPaths {
    pub fn from_environment() -> Result<Self, CredentialError> {
        let root = match env::var_os("ATHENA_HOME") {
            Some(path) if !path.is_empty() => PathBuf::from(path),
            _ => {
                let home = env::var_os("HOME").ok_or(CredentialError::MissingHome)?;
                PathBuf::from(home).join(".athena")
            }
        };
        Ok(Self { root })
    }

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn user_credentials(&self) -> PathBuf {
        self.root.join("credentials.json")
    }

    pub fn endpoint_root(&self, endpoint_id: &str) -> PathBuf {
        self.root.join("compute-endpoints").join(endpoint_id)
    }

    fn endpoint_credentials(&self, endpoint_id: &str) -> PathBuf {
        self.endpoint_root(endpoint_id).join("credentials.json")
    }

    pub fn resolve_server(&self, explicit: Option<&str>) -> Result<String, CredentialError> {
        if let Some(explicit) = explicit.filter(|value| !value.trim().is_empty()) {
            return normalize_server_url(explicit);
        }
        if let Ok(server) = env::var("ATHENA_SERVER_URL") {
            if !server.trim().is_empty() {
                return normalize_server_url(&server);
            }
        }
        let store = self.load_store()?;
        match store.default_server {
            Some(server) => normalize_server_url(&server),
            None => Ok(DEFAULT_SERVER_URL.to_owned()),
        }
    }

    pub fn user(&self, server: &str) -> Result<Option<UserCredential>, CredentialError> {
        let server = normalize_server_url(server)?;
        Ok(self.load_store()?.servers.remove(&server))
    }

    pub fn save_user(
        &self,
        server: &str,
        credential: UserCredential,
        make_default: bool,
    ) -> Result<(), CredentialError> {
        validate_token(&credential.access_token)?;
        if let Some(refresh) = credential.refresh_token.as_deref() {
            validate_token(refresh)?;
        }
        let server = normalize_server_url(server)?;
        let mut store = self.load_store()?;
        store.servers.insert(server.clone(), credential);
        if make_default {
            store.default_server = Some(server);
        }
        atomic_json_write(&self.user_credentials(), &store)
    }

    pub fn clear_user(&self, server: Option<&str>) -> Result<(), CredentialError> {
        let path = self.user_credentials();
        if let Some(server) = server {
            let server = normalize_server_url(server)?;
            let mut store = self.load_store()?;
            store.servers.remove(&server);
            if store.default_server.as_deref() == Some(&server) {
                store.default_server = None;
            }
            if store.servers.is_empty() && store.default_server.is_none() {
                remove_if_present(&path)?;
            } else {
                atomic_json_write(&path, &store)?;
            }
            self.clear_endpoint_credentials_for_server(&server)?;
        } else {
            remove_if_present(&path)?;
            let endpoint_dir = self.root.join("compute-endpoints");
            if endpoint_dir.is_dir() {
                for entry in fs::read_dir(endpoint_dir)? {
                    let entry = entry?;
                    remove_if_present(&entry.path().join("credentials.json"))?;
                }
            }
        }
        Ok(())
    }

    pub fn endpoint(
        &self,
        endpoint_id: &str,
    ) -> Result<Option<EndpointCredential>, CredentialError> {
        read_optional_json(&self.endpoint_credentials(endpoint_id))
    }

    pub fn save_endpoint(
        &self,
        endpoint_id: &str,
        credential: EndpointCredential,
    ) -> Result<(), CredentialError> {
        validate_identifier(endpoint_id)?;
        validate_token(&credential.access_token)?;
        validate_token(&credential.refresh_token)?;
        let credential = EndpointCredential {
            server_url: normalize_server_url(&credential.server_url)?,
            ..credential
        };
        atomic_json_write(&self.endpoint_credentials(endpoint_id), &credential)
    }

    fn load_store(&self) -> Result<CredentialStore, CredentialError> {
        Ok(read_optional_json(&self.user_credentials())?.unwrap_or_default())
    }

    fn clear_endpoint_credentials_for_server(
        &self,
        normalized_server: &str,
    ) -> Result<(), CredentialError> {
        let endpoint_dir = self.root.join("compute-endpoints");
        if !endpoint_dir.is_dir() {
            return Ok(());
        }
        for entry in fs::read_dir(endpoint_dir)? {
            let entry = entry?;
            let path = entry.path().join("credentials.json");
            let Some(credential) = read_optional_json::<EndpointCredential>(&path)? else {
                continue;
            };
            if normalize_server_url(&credential.server_url)? == normalized_server {
                remove_if_present(&path)?;
            }
        }
        Ok(())
    }
}

pub fn normalize_server_url(raw: &str) -> Result<String, CredentialError> {
    let trimmed = raw.trim().trim_end_matches('/');
    let url =
        Url::parse(trimmed).map_err(|error| CredentialError::InvalidServer(error.to_string()))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || (url.scheme() == "http"
            && !matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "::1")))
        || url.username() != ""
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !matches!(url.path(), "" | "/")
    {
        return Err(CredentialError::InvalidServer(
            "expected an HTTPS origin (or loopback HTTP for development) without credentials, \
             path, query, or fragment"
                .to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

fn validate_token(token: &str) -> Result<(), CredentialError> {
    if token.trim().is_empty() || token.contains(['\0', '\n', '\r']) {
        return Err(CredentialError::Json(serde_json::Error::io(
            io::Error::new(io::ErrorKind::InvalidInput, "token is empty or malformed"),
        )));
    }
    Ok(())
}

fn validate_identifier(identifier: &str) -> Result<(), CredentialError> {
    if identifier.is_empty()
        || identifier.contains(['/', '\\', '\0'])
        || matches!(identifier, "." | "..")
    {
        return Err(CredentialError::Json(serde_json::Error::io(
            io::Error::new(io::ErrorKind::InvalidInput, "invalid endpoint identifier"),
        )));
    }
    Ok(())
}

fn read_optional_json<T: DeserializeOwned>(path: &Path) -> Result<Option<T>, CredentialError> {
    match fs::read(path) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn atomic_json_write(path: &Path, value: &impl Serialize) -> Result<(), CredentialError> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no parent"))?;
    fs::create_dir_all(parent)?;
    fs::set_permissions(parent, fs::Permissions::from_mode(0o700))?;
    let temporary = temporary_path(path);
    let bytes = serde_json::to_vec_pretty(value)?;
    let result = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result?;
    Ok(())
}

fn temporary_path(path: &Path) -> PathBuf {
    let mut name = path
        .file_name()
        .map(OsString::from)
        .unwrap_or_else(|| OsString::from("credentials"));
    name.push(format!(".{}.tmp", uuid::Uuid::new_v4().simple()));
    path.with_file_name(name)
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {
            if let Some(parent) = path.parent() {
                let _ = File::open(parent).and_then(|directory| directory.sync_all());
            }
            Ok(())
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credential_debug_output_redacts_tokens() {
        let user = UserCredential {
            access_token: "user-access-secret".to_owned(),
            refresh_token: Some("user-refresh-secret".to_owned()),
            email: Some("user@example.test".to_owned()),
        };
        let endpoint = EndpointCredential {
            server_url: "https://example.test".to_owned(),
            access_token: "endpoint-access-secret".to_owned(),
            refresh_token: "endpoint-refresh-secret".to_owned(),
        };
        let output = format!("{user:?} {endpoint:?}");
        assert!(!output.contains("access-secret"));
        assert!(!output.contains("refresh-secret"));
        assert!(output.contains("<redacted>"));
    }

    #[test]
    fn credentials_are_atomic_private_and_separate_from_journal() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let paths = CredentialPaths::new(directory.path());
        paths
            .save_user(
                "https://example.test/",
                UserCredential {
                    access_token: "access".to_owned(),
                    refresh_token: Some("refresh".to_owned()),
                    email: Some("user@example.test".to_owned()),
                },
                true,
            )
            .expect("save user");
        assert_eq!(
            paths.resolve_server(None).expect("server"),
            "https://example.test"
        );
        assert_eq!(
            paths
                .user("https://example.test")
                .expect("user")
                .expect("credential")
                .email
                .as_deref(),
            Some("user@example.test")
        );
        let mode = fs::metadata(paths.user_credentials())
            .expect("metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);
        let stored: serde_json::Value =
            serde_json::from_slice(&fs::read(paths.user_credentials()).expect("credentials"))
                .expect("credential JSON");
        assert!(stored.get("version").is_none());
    }

    #[test]
    fn endpoint_credentials_are_scoped_and_clear_with_server_logout() {
        let directory = tempfile::tempdir().expect("temporary directory");
        let paths = CredentialPaths::new(directory.path());
        paths
            .save_endpoint(
                "endpoint-1",
                EndpointCredential {
                    server_url: "https://example.test".to_owned(),
                    access_token: "endpoint-access".to_owned(),
                    refresh_token: "endpoint-refresh".to_owned(),
                },
            )
            .expect("save endpoint");
        assert!(paths.endpoint("endpoint-1").expect("load").is_some());
        paths
            .clear_user(Some("https://example.test"))
            .expect("clear server");
        assert!(paths.endpoint("endpoint-1").expect("load").is_none());
    }

    #[test]
    fn server_must_be_an_origin() {
        assert!(normalize_server_url("https://example.test").is_ok());
        assert!(normalize_server_url("http://127.0.0.1:8000").is_ok());
        assert!(normalize_server_url("http://example.test").is_err());
        assert!(normalize_server_url("https://example.test/api").is_err());
        assert!(normalize_server_url("file:///tmp/server").is_err());
    }
}
