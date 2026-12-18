use std::{
    collections::BTreeSet,
    fs::{self, File, OpenOptions},
    io::{Read, Write},
    path::{Component, Path, PathBuf},
};

use athena_proto::{
    runtime::endpoint::v1::{ConfigSummary, WorkspaceFileMatch},
    value::v1::{encoded_value, EncodedValue},
};
use regex::Regex;
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{ApplicationResult, EndpointApplicationError};

pub const CONFIG_DOCUMENT_CODEC: &str = "athena.config.document.v1+json";
pub const CONFIG_DOCUMENT_MEDIA_TYPE: &str = "application/json";
const MAX_CONFIG_BYTES: usize = 8 * 1024 * 1024;
const MAX_WORKSPACE_FILE_BYTES: usize = 64 * 1024 * 1024;
const MAX_SEARCH_FILE_BYTES: u64 = 8 * 1024 * 1024;
const MAX_SEARCH_TOTAL_BYTES: u64 = 64 * 1024 * 1024;
const MAX_SEARCH_MATCHES: usize = 10_000;
const MAX_SEARCH_LINE_BYTES: usize = 16 * 1024;
const MAX_WALK_FILES: usize = 100_000;
const SKIP_DIRECTORIES: &[&str] = &[
    ".git",
    ".athena",
    ".venv",
    "venv",
    "node_modules",
    "__pycache__",
    ".tox",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
];

pub(super) fn resolve_workspace_path(
    root: &Path,
    raw_path: &str,
    must_exist: bool,
) -> ApplicationResult<PathBuf> {
    if raw_path.trim() != raw_path || raw_path.is_empty() || raw_path.contains('\0') {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "workspace path must be a non-empty trimmed repository-relative path",
        ));
    }
    let relative = Path::new(raw_path);
    if relative.is_absolute()
        || relative.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            format!("workspace path must be repository-relative: {raw_path}"),
        ));
    }
    let root = root.canonicalize().map_err(|error| {
        EndpointApplicationError::known_not_found(
            "workspace_missing",
            format!("could not resolve workspace root: {error}"),
        )
    })?;
    let mut candidate = root.clone();
    for component in relative.components() {
        let Component::Normal(part) = component else {
            continue;
        };
        if candidate == root && matches!(part.to_str(), Some(".git" | ".athena")) {
            return Err(EndpointApplicationError::known_permission_denied(
                "protected_path",
                "workspace operations cannot access endpoint or Git control directories",
            ));
        }
        candidate.push(part);
        match fs::symlink_metadata(&candidate) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "symlink_path",
                    format!("workspace path traverses a symlink: {raw_path}"),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if must_exist {
                    return Err(EndpointApplicationError::known_not_found(
                        "file_not_found",
                        format!("workspace file not found: {raw_path}"),
                    ));
                }
            }
            Err(error) => {
                return Err(EndpointApplicationError::known_unavailable(
                    "file_io_failed",
                    format!("could not inspect workspace path {raw_path}: {error}"),
                ));
            }
        }
    }
    Ok(candidate)
}

pub(super) fn read_workspace_file(
    root: &Path,
    relative_path: &str,
    max_bytes: u64,
) -> ApplicationResult<(Vec<u8>, Vec<u8>)> {
    let max_bytes = usize::try_from(max_bytes)
        .ok()
        .filter(|value| *value > 0 && *value <= MAX_WORKSPACE_FILE_BYTES)
        .ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_limit",
                format!("max_bytes must be between 1 and {MAX_WORKSPACE_FILE_BYTES}"),
            )
        })?;
    let path = resolve_workspace_path(root, relative_path, true)?;
    let metadata = fs::metadata(&path).map_err(file_io_error)?;
    if !metadata.is_file() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_file",
            format!("{relative_path} is not a regular file"),
        ));
    }
    if metadata.len() > max_bytes as u64 {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "file_too_large",
            format!("{relative_path} exceeds the requested {max_bytes}-byte limit"),
        ));
    }
    let content = fs::read(&path).map_err(file_io_error)?;
    let digest = Sha256::digest(&content).to_vec();
    Ok((content, digest))
}

pub(super) fn write_workspace_file(
    root: &Path,
    relative_path: &str,
    content: &[u8],
    expected_sha256: Option<&[u8]>,
) -> ApplicationResult<Vec<u8>> {
    if content.len() > MAX_WORKSPACE_FILE_BYTES {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "file_too_large",
            format!("workspace file exceeds {MAX_WORKSPACE_FILE_BYTES} bytes"),
        ));
    }
    let path = resolve_workspace_path(root, relative_path, false)?;
    let desired_sha256 = Sha256::digest(content).to_vec();
    compare_expected_digest(&path, expected_sha256, &desired_sha256)?;
    create_safe_parent_directories(root, &path)?;
    atomic_write(&path, content)?;
    Ok(desired_sha256)
}

pub(super) fn list_configs(root: &Path) -> ApplicationResult<Vec<ConfigSummary>> {
    let root = root.canonicalize().map_err(file_io_error)?;
    let files = walk_workspace_files(&root, Some(&["yaml", "yml"]))?;
    let mut configs = Vec::with_capacity(files.len());
    for path in files {
        let bytes = bounded_read(&path, MAX_CONFIG_BYTES)?;
        let relative = path
            .strip_prefix(&root)
            .map_err(|_| {
                EndpointApplicationError::known_invalid_argument(
                    "invalid_path",
                    "config escaped workspace root",
                )
            })?
            .to_string_lossy()
            .into_owned();
        configs.push(ConfigSummary {
            config_path: relative,
            sha256: Sha256::digest(&bytes).to_vec(),
        });
    }
    configs.sort_by(|left, right| left.config_path.cmp(&right.config_path));
    Ok(configs)
}

pub(super) fn read_config(root: &Path, relative_path: &str) -> ApplicationResult<(Value, Vec<u8>)> {
    require_yaml_path(relative_path)?;
    let path = resolve_workspace_path(root, relative_path, true)?;
    let bytes = bounded_read(&path, MAX_CONFIG_BYTES)?;
    let value = parse_yaml_mapping(&bytes, relative_path)?;
    Ok((value, Sha256::digest(&bytes).to_vec()))
}

pub(super) fn encode_config_document(value: &Value) -> ApplicationResult<EncodedValue> {
    let bytes = serde_json::to_vec(value).map_err(|error| {
        EndpointApplicationError::known_failed_precondition(
            "invalid_config",
            format!("could not encode config document: {error}"),
        )
    })?;
    if bytes.len() > MAX_CONFIG_BYTES {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "config_too_large",
            format!("config document exceeds {MAX_CONFIG_BYTES} bytes"),
        ));
    }
    Ok(EncodedValue {
        codec: CONFIG_DOCUMENT_CODEC.to_owned(),
        body: Some(encoded_value::Body::InlineBytes(bytes)),
        media_type: Some(CONFIG_DOCUMENT_MEDIA_TYPE.to_owned()),
        schema_uri: None,
    })
}

pub(super) fn search_workspace_files(
    root: &Path,
    query: &str,
    relative_paths: &[String],
    max_matches: u32,
) -> ApplicationResult<(Vec<WorkspaceFileMatch>, bool)> {
    let root = root.canonicalize().map_err(file_io_error)?;
    if query.trim() != query || query.is_empty() || query.len() > 4096 {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_query",
            "search query must be a non-empty trimmed expression of at most 4096 bytes",
        ));
    }
    let expression = Regex::new(query).map_err(|error| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_query",
            format!("search query is not a valid regular expression: {error}"),
        )
    })?;
    let limit = if max_matches == 0 {
        100
    } else {
        usize::try_from(max_matches)
            .unwrap_or(MAX_SEARCH_MATCHES)
            .min(MAX_SEARCH_MATCHES)
    };
    let paths = if relative_paths.is_empty() {
        walk_workspace_files(&root, None)?
    } else {
        let mut paths = Vec::with_capacity(relative_paths.len());
        let mut seen = BTreeSet::new();
        for relative_path in relative_paths {
            let path = resolve_workspace_path(&root, relative_path, true)?;
            if !path.is_file() {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_file",
                    format!("{relative_path} is not a regular file"),
                ));
            }
            if seen.insert(path.clone()) {
                paths.push(path);
            }
        }
        paths
    };

    let mut matches = Vec::new();
    let mut scanned_bytes = 0_u64;
    for path in paths {
        let metadata = fs::metadata(&path).map_err(file_io_error)?;
        if metadata.len() > MAX_SEARCH_FILE_BYTES
            || scanned_bytes.saturating_add(metadata.len()) > MAX_SEARCH_TOTAL_BYTES
        {
            continue;
        }
        scanned_bytes += metadata.len();
        let bytes = fs::read(&path).map_err(file_io_error)?;
        if bytes.contains(&0) {
            continue;
        }
        let Ok(content) = std::str::from_utf8(&bytes) else {
            continue;
        };
        let relative_path = path
            .strip_prefix(&root)
            .expect("walked file remains below workspace")
            .to_string_lossy()
            .into_owned();
        let mut line_offset = 0_usize;
        for line in content.split_inclusive('\n') {
            let visible = line.strip_suffix('\n').unwrap_or(line);
            if let Some(found) = expression.find(visible) {
                let rendered = if visible.len() <= MAX_SEARCH_LINE_BYTES {
                    visible.to_owned()
                } else {
                    String::from_utf8_lossy(&visible.as_bytes()[..MAX_SEARCH_LINE_BYTES])
                        .into_owned()
                };
                matches.push(WorkspaceFileMatch {
                    relative_path: relative_path.clone(),
                    byte_offset: u64::try_from(line_offset + found.start()).unwrap_or(u64::MAX),
                    line: rendered,
                });
                if matches.len() == limit {
                    return Ok((matches, true));
                }
            }
            line_offset += line.len();
        }
    }
    Ok((matches, false))
}

pub(super) fn walk_workspace_files(
    root: &Path,
    extensions: Option<&[&str]>,
) -> ApplicationResult<Vec<PathBuf>> {
    fn visit(
        root: &Path,
        directory: &Path,
        extensions: Option<&[&str]>,
        files: &mut Vec<PathBuf>,
    ) -> ApplicationResult<()> {
        for entry in fs::read_dir(directory).map_err(file_io_error)? {
            let entry = entry.map_err(file_io_error)?;
            let file_type = entry.file_type().map_err(file_io_error)?;
            if file_type.is_symlink() {
                continue;
            }
            let path = entry.path();
            if file_type.is_dir() {
                let name = entry.file_name();
                if SKIP_DIRECTORIES
                    .iter()
                    .any(|skipped| name == std::ffi::OsStr::new(skipped))
                {
                    continue;
                }
                visit(root, &path, extensions, files)?;
            } else if file_type.is_file()
                && extensions.is_none_or(|extensions| {
                    path.extension()
                        .and_then(|extension| extension.to_str())
                        .is_some_and(|extension| {
                            extensions
                                .iter()
                                .any(|candidate| extension.eq_ignore_ascii_case(candidate))
                        })
                })
            {
                if files.len() == MAX_WALK_FILES {
                    return Err(EndpointApplicationError::known_resource_exhausted(
                        "workspace_too_large",
                        format!("workspace contains more than {MAX_WALK_FILES} files"),
                    ));
                }
                let _ = path.strip_prefix(root).map_err(|_| {
                    EndpointApplicationError::known_invalid_argument(
                        "invalid_path",
                        "walk escaped workspace root",
                    )
                })?;
                files.push(path);
            }
        }
        Ok(())
    }

    let root = root.canonicalize().map_err(file_io_error)?;
    let mut files = Vec::new();
    visit(&root, &root, extensions, &mut files)?;
    files.sort();
    Ok(files)
}

fn require_yaml_path(relative_path: &str) -> ApplicationResult<()> {
    if Path::new(relative_path)
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| matches!(extension.to_ascii_lowercase().as_str(), "yaml" | "yml"))
    {
        Ok(())
    } else {
        Err(EndpointApplicationError::known_invalid_argument(
            "invalid_config_path",
            "config_path must name a repository-relative .yaml or .yml file",
        ))
    }
}

fn bounded_read(path: &Path, limit: usize) -> ApplicationResult<Vec<u8>> {
    let metadata = fs::metadata(path).map_err(file_io_error)?;
    if !metadata.is_file() {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_file",
            format!("{} is not a regular file", path.display()),
        ));
    }
    if metadata.len() > limit as u64 {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "file_too_large",
            format!("{} exceeds {limit} bytes", path.display()),
        ));
    }
    let file = File::open(path).map_err(file_io_error)?;
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    file.take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(file_io_error)?;
    if bytes.len() > limit {
        return Err(EndpointApplicationError::known_resource_exhausted(
            "file_too_large",
            format!("{} exceeds {limit} bytes", path.display()),
        ));
    }
    Ok(bytes)
}

fn parse_yaml_mapping(bytes: &[u8], relative_path: &str) -> ApplicationResult<Value> {
    let value: Value = serde_yaml::from_slice(bytes).map_err(|error| {
        EndpointApplicationError::known_failed_precondition(
            "invalid_config",
            format!("invalid YAML in {relative_path}: {error}"),
        )
    })?;
    match value {
        Value::Null => Ok(Value::Object(Default::default())),
        Value::Object(_) => Ok(value),
        _ => Err(EndpointApplicationError::known_failed_precondition(
            "invalid_config",
            format!("{relative_path} must contain a mapping"),
        )),
    }
}

fn compare_expected_digest(
    path: &Path,
    expected_sha256: Option<&[u8]>,
    desired_sha256: &[u8],
) -> ApplicationResult<()> {
    let Some(expected) = expected_sha256 else {
        return Ok(());
    };
    if expected.len() != 32 {
        return Err(EndpointApplicationError::known_invalid_argument(
            "invalid_digest",
            "expected_sha256 must contain exactly 32 bytes",
        ));
    }
    let actual = match fs::read(path) {
        Ok(bytes) => Some(Sha256::digest(bytes).to_vec()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(file_io_error(error)),
    };
    if actual.as_deref() == Some(expected) || actual.as_deref() == Some(desired_sha256) {
        Ok(())
    } else {
        Err(EndpointApplicationError::known_conflict(
            "cas_mismatch",
            "workspace file changed since it was read",
        ))
    }
}

fn create_safe_parent_directories(root: &Path, path: &Path) -> ApplicationResult<()> {
    let root = root.canonicalize().map_err(file_io_error)?;
    let parent = path.parent().ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "workspace file path has no parent",
        )
    })?;
    let relative = parent.strip_prefix(&root).map_err(|_| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "workspace file escaped its root",
        )
    })?;
    let mut current = root;
    for component in relative.components() {
        let Component::Normal(part) = component else {
            continue;
        };
        current.push(part);
        match fs::symlink_metadata(&current) {
            Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                return Err(EndpointApplicationError::known_invalid_argument(
                    "invalid_path",
                    format!(
                        "workspace parent is not a safe directory: {}",
                        current.display()
                    ),
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir(&current).map_err(file_io_error)?;
            }
            Err(error) => return Err(file_io_error(error)),
        }
    }
    Ok(())
}

fn atomic_write(path: &Path, content: &[u8]) -> ApplicationResult<()> {
    let parent = path.parent().ok_or_else(|| {
        EndpointApplicationError::known_invalid_argument(
            "invalid_path",
            "workspace file path has no parent",
        )
    })?;
    let temporary = parent.join(format!(".athena-write-{}.tmp", Uuid::new_v4().simple()));
    let existing_permissions = fs::metadata(path)
        .ok()
        .map(|metadata| metadata.permissions());
    let result = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        file.write_all(content)?;
        if let Some(permissions) = existing_permissions {
            file.set_permissions(permissions)?;
        }
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result.map_err(file_io_error)
}

fn file_io_error(error: std::io::Error) -> crate::endpoint_runtime::EndpointApplicationError {
    EndpointApplicationError::known_unavailable("file_io_failed", error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_reads_preserve_typed_values_and_file_digest() {
        let workspace = tempfile::tempdir().unwrap();
        let content = b"model:\n  depth: 2\nenabled: true\n";
        fs::write(workspace.path().join("train.yaml"), content).unwrap();
        let (document, digest) = read_config(workspace.path(), "train.yaml").unwrap();
        assert_eq!(
            document,
            serde_json::json!({"model": {"depth": 2}, "enabled": true})
        );
        assert_eq!(digest, Sha256::digest(content).to_vec());
    }

    #[cfg(unix)]
    #[test]
    fn workspace_paths_reject_traversal_and_symlinks() {
        use std::os::unix::fs::symlink;

        let workspace = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        symlink(outside.path(), workspace.path().join("linked")).unwrap();

        assert!(resolve_workspace_path(workspace.path(), "../outside", false).is_err());
        assert!(resolve_workspace_path(workspace.path(), ".git/config", false).is_err());
        assert!(resolve_workspace_path(workspace.path(), "linked/file", false).is_err());
    }

    #[test]
    fn file_write_cas_rejects_stale_content() {
        let workspace = tempfile::tempdir().unwrap();
        let digest = write_workspace_file(workspace.path(), "notes.txt", b"one", None).unwrap();
        write_workspace_file(
            workspace.path(),
            "notes.txt",
            b"two",
            Some(digest.as_slice()),
        )
        .unwrap();

        let error = write_workspace_file(
            workspace.path(),
            "notes.txt",
            b"three",
            Some(digest.as_slice()),
        )
        .unwrap_err();
        assert_eq!(error.code, "cas_mismatch");
    }

    #[test]
    fn file_cas_replays_are_idempotent() {
        let workspace = tempfile::tempdir().unwrap();
        let original = write_workspace_file(workspace.path(), "notes.txt", b"one", None).unwrap();
        let updated = write_workspace_file(
            workspace.path(),
            "notes.txt",
            b"two",
            Some(original.as_slice()),
        )
        .unwrap();
        assert_eq!(
            write_workspace_file(
                workspace.path(),
                "notes.txt",
                b"two",
                Some(original.as_slice()),
            )
            .unwrap(),
            updated
        );
    }
}
