//! Filesystem identity shared by scanner and block image specifications.
use super::{files::resolve_workspace_path, ApplicationResult, EndpointApplicationError};
use athena_core_control::image_specs::ImageSpec;
use athena_proto::discovery::v1::{BuildArgument, DockerfileImageSpec, ImageFingerprintMode};
use regex::Regex;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{self, Read},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};
use tokio_util::sync::CancellationToken;

/// Docker reads a filesystem context, not a Git file list. Hash precisely the
/// available context entries (including modes and symlink targets), honoring
/// Dockerfile-specific ignore rules. Source stability is owned by the caller.
pub(super) async fn fingerprint(
    root: &Path,
    mut spec: ImageSpec,
    cancellation: &CancellationToken,
) -> ApplicationResult<ImageSpec> {
    spec.validate().map_err(invalid_spec)?;
    spec.context_digest = None;
    if spec.fingerprint_mode == "commit" {
        return Ok(spec);
    }
    let root = root.canonicalize().map_err(io_error)?;
    let cancellation = cancellation.clone();
    tokio::task::spawn_blocking(move || {
        spec.context_digest = Some(context_digest(&root, &spec, &cancellation)?);
        Ok(spec)
    })
    .await
    .map_err(|error| {
        EndpointApplicationError::known_unavailable(
            "image_context_failed",
            format!("image context worker failed: {error}"),
        )
    })?
}

fn context_digest(
    root: &Path,
    spec: &ImageSpec,
    cancellation: &CancellationToken,
) -> ApplicationResult<String> {
    let context = resolve_workspace_path(root, &spec.context, true)?;
    let dockerfile = resolve_workspace_path(root, &spec.dockerfile, true)?;
    if !context.is_dir() || !dockerfile.is_file() {
        return Err(invalid_spec(
            "image context must be a directory and Dockerfile a regular file",
        ));
    }
    let specific = PathBuf::from(format!("{}.dockerignore", dockerfile.display()));
    let ignore = if specific.try_exists().map_err(io_error)? {
        specific
    } else {
        context.join(".dockerignore")
    };
    let patterns = if ignore.try_exists().map_err(io_error)? {
        load_dockerignore(&ignore)?
    } else {
        Vec::new()
    };
    let mut digest = Sha256::new();
    // This namespace and entry encoding are persisted identity, independent of
    // Athena releases. Keep them stable with the fingerprint format test vectors.
    digest.update(b"athena-docker-context\0");
    hash_entry(&mut digest, "dockerfile", &dockerfile, cancellation)?;
    // Ignore rules are build inputs even when they exclude themselves.
    if ignore.try_exists().map_err(io_error)? {
        hash_entry(&mut digest, "dockerignore", &ignore, cancellation)?;
    }
    hash_directory(&mut digest, &context, &context, &patterns, cancellation)?;
    Ok(format!("{:x}", digest.finalize()))
}

fn hash_directory(
    digest: &mut Sha256,
    context: &Path,
    directory: &Path,
    patterns: &[DockerignorePattern],
    cancellation: &CancellationToken,
) -> ApplicationResult<()> {
    check_cancelled(cancellation)?;
    let mut entries = fs::read_dir(directory)
        .map_err(io_error)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io_error)?;
    entries.sort_by_key(|entry| entry.file_name());
    for entry in entries {
        check_cancelled(cancellation)?;
        let path = entry.path();
        let relative = path
            .strip_prefix(context)
            .expect("walk stays inside context")
            .to_str()
            .ok_or_else(|| invalid_spec("image context contains a non-UTF-8 path"))?;
        let ignored = dockerignore_ignored(relative, patterns);
        if !ignored {
            hash_entry(digest, relative, &path, cancellation)?;
        }
        if entry.file_type().map_err(io_error)?.is_dir()
            && (!ignored || patterns.iter().any(|pattern| pattern.negated))
        {
            hash_directory(digest, context, &path, patterns, cancellation)?;
        }
    }
    Ok(())
}

fn hash_entry(
    digest: &mut Sha256,
    label: &str,
    path: &Path,
    cancellation: &CancellationToken,
) -> ApplicationResult<()> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    digest.update(label.as_bytes());
    digest.update([0]);
    digest.update((metadata.permissions().mode() & 0o7777).to_le_bytes());
    if metadata.file_type().is_symlink() {
        digest.update(b"symlink\0");
        let target = fs::read_link(path).map_err(io_error)?;
        let target = target
            .to_str()
            .ok_or_else(|| invalid_spec("image context contains a non-UTF-8 symlink"))?;
        digest.update(target.as_bytes());
    } else if metadata.is_dir() {
        digest.update(b"directory\0");
    } else if metadata.is_file() {
        digest.update(b"file\0");
        digest.update(metadata.len().to_le_bytes());
        let mut file = File::open(path).map_err(io_error)?;
        let mut buffer = vec![0u8; 1024 * 1024];
        loop {
            check_cancelled(cancellation)?;
            let read = file.read(&mut buffer).map_err(io_error)?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
    } else {
        return Err(invalid_spec(format!(
            "unsupported image context entry: {label}"
        )));
    }
    digest.update([0]);
    Ok(())
}

struct DockerignorePattern {
    negated: bool,
    regex: Regex,
}

fn load_dockerignore(path: &Path) -> ApplicationResult<Vec<DockerignorePattern>> {
    let metadata = fs::symlink_metadata(path).map_err(io_error)?;
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err(invalid_spec("Docker ignore file must be a regular file"));
    }
    fs::read_to_string(path)
        .map_err(io_error)?
        .trim_start_matches('\u{feff}')
        .lines()
        .filter(|line| !line.starts_with('#'))
        .map(str::trim)
        .filter(|line| !line.is_empty() && *line != ".")
        .map(compile_dockerignore_pattern)
        .collect()
}

// Docker patterns are rooted at the context. Parent matches cover descendants;
// ** is the explicit cross-directory wildcard. See moby/patternmatcher.
fn compile_dockerignore_pattern(raw: &str) -> ApplicationResult<DockerignorePattern> {
    let (negated, raw) = raw
        .strip_prefix('!')
        .map_or((false, raw), |rest| (true, rest));
    if raw.is_empty() {
        return Err(invalid_spec("empty Docker ignore exception"));
    }
    let mut parts = Vec::new();
    for part in raw.trim().trim_matches('/').split('/') {
        match part {
            "" | "." => {}
            ".." => {
                parts.pop();
            }
            part => parts.push(part),
        }
    }
    let pattern = parts.join("/");
    let mut chars = pattern.chars().peekable();
    let mut expression = String::from("(?s)^");
    while let Some(character) = chars.next() {
        match character {
            '*' if chars.peek() == Some(&'*') => {
                chars.next();
                if chars.peek() == Some(&'/') {
                    chars.next();
                }
                expression.push_str(if chars.peek().is_none() {
                    ".*"
                } else {
                    "(?:.*/)?"
                });
            }
            '*' => expression.push_str("[^/]*"),
            '?' => expression.push_str("[^/]"),
            '\\' => {
                let escaped = chars
                    .next()
                    .ok_or_else(|| invalid_spec("unfinished Docker ignore escape"))?;
                expression.push_str(&regex::escape(&escaped.to_string()));
            }
            '[' => {
                expression.push('[');
                let mut closed = false;
                for character in chars.by_ref() {
                    expression.push(character);
                    if character == ']' {
                        closed = true;
                        break;
                    }
                }
                if !closed {
                    return Err(invalid_spec("unclosed Docker ignore character class"));
                }
            }
            character => expression.push_str(&regex::escape(&character.to_string())),
        }
    }
    expression.push_str("(?:/.*)?$");
    let regex = Regex::new(&expression)
        .map_err(|error| invalid_spec(format!("invalid Docker ignore pattern '{raw}': {error}")))?;
    Ok(DockerignorePattern { negated, regex })
}

fn dockerignore_ignored(relative: &str, patterns: &[DockerignorePattern]) -> bool {
    patterns
        .iter()
        .filter(|pattern| pattern.regex.is_match(relative))
        .last()
        .is_some_and(|pattern| !pattern.negated)
}

fn check_cancelled(cancellation: &CancellationToken) -> ApplicationResult<()> {
    if cancellation.is_cancelled() {
        Err(EndpointApplicationError::known_failed_precondition(
            "cancelled",
            "image context inspection was cancelled",
        ))
    } else {
        Ok(())
    }
}

fn invalid_spec(message: impl Into<String>) -> EndpointApplicationError {
    EndpointApplicationError::known_invalid_argument("invalid_image_spec", message)
}
fn io_error(error: io::Error) -> EndpointApplicationError {
    EndpointApplicationError::known_unavailable("image_context_io_failed", error.to_string())
}
pub(super) async fn fingerprint_blocks(
    root: &Path,
    registry: &mut athena_proto::discovery::v1::BlockRegistry,
    issues: &mut Vec<athena_proto::discovery::v1::DiscoveryIssue>,
    cancellation: &CancellationToken,
) -> ApplicationResult<()> {
    use athena_proto::discovery::v1::{
        DiscoveryIssue, DiscoveryIssueSeverity, DiscoveryIssueStage,
    };
    // Specs commonly repeat across blocks; read each distinct context once per scan.
    let mut digests: std::collections::BTreeMap<(String, String), String> =
        std::collections::BTreeMap::new();
    for block in &mut registry.blocks {
        let Some(wire_spec) = block
            .environment
            .as_mut()
            .and_then(|environment| environment.image_spec.as_mut())
        else {
            continue;
        };
        wire_spec.context_digest = None;
        let fingerprinted: ApplicationResult<ImageSpec> = async {
            let mut spec = spec_from_wire(wire_spec)?;
            if spec.fingerprint_mode == "commit" {
                return Ok(spec);
            }
            let key = (spec.context.clone(), spec.dockerfile.clone());
            if let Some(digest) = digests.get(&key) {
                spec.context_digest = Some(digest.clone());
                return Ok(spec);
            }
            let spec = fingerprint(root, spec, cancellation).await?;
            if let Some(digest) = &spec.context_digest {
                digests.insert(key, digest.clone());
            }
            Ok(spec)
        }
        .await;
        match fingerprinted {
            Ok(spec) => {
                wire_spec.context_digest = spec.context_digest;
            }
            Err(error) if cancellation.is_cancelled() => return Err(error),
            Err(error) => {
                let (file, function) = block
                    .block_key
                    .rsplit_once(':')
                    .unwrap_or((&block.block_key, ""));
                issues.push(DiscoveryIssue {
                    stage: DiscoveryIssueStage::Scanner as i32,
                    severity: DiscoveryIssueSeverity::Error as i32,
                    message: error.to_string(),
                    error_code: Some(error.code),
                    language: Some(block.language.clone()),
                    file: Some(file.to_owned()),
                    function: Some(function.to_owned()),
                    ..DiscoveryIssue::default()
                });
            }
        }
    }
    Ok(())
}

pub(super) fn spec_from_wire(spec: &DockerfileImageSpec) -> ApplicationResult<ImageSpec> {
    let defaults = ImageSpec::default();
    let fingerprint_mode = match spec.fingerprint_mode.map(ImageFingerprintMode::try_from) {
        None => defaults.fingerprint_mode.as_str(),
        Some(Ok(ImageFingerprintMode::Commit)) => "commit",
        Some(Ok(ImageFingerprintMode::ContextDigest)) => "context_digest",
        _ => return Err(invalid_spec("image_spec fingerprint_mode is invalid")),
    };
    let mut build_args = BTreeMap::new();
    for argument in &spec.build_arguments {
        if build_args
            .insert(argument.name.clone(), argument.value.clone())
            .is_some()
        {
            return Err(invalid_spec(
                "image_spec build argument names must be unique",
            ));
        }
    }
    let result = ImageSpec {
        dockerfile: spec.dockerfile.clone().unwrap_or(defaults.dockerfile),
        context: spec.context.clone().unwrap_or(defaults.context),
        target: spec.target.clone(),
        platform: spec.platform.clone().unwrap_or(defaults.platform),
        build_args,
        fingerprint_mode: fingerprint_mode.to_owned(),
        context_digest: spec.context_digest.clone(),
        kind: "dockerfile".to_owned(),
    };
    result.validate().map_err(invalid_spec)?;
    Ok(result)
}

pub(super) fn spec_to_wire(spec: &ImageSpec) -> DockerfileImageSpec {
    DockerfileImageSpec {
        dockerfile: Some(spec.dockerfile.clone()),
        context: Some(spec.context.clone()),
        target: spec.target.clone(),
        platform: Some(spec.platform.clone()),
        build_arguments: spec
            .build_args
            .iter()
            .map(|(name, value)| BuildArgument {
                name: name.clone(),
                value: value.clone(),
            })
            .collect(),
        fingerprint_mode: Some(if spec.fingerprint_mode == "commit" {
            ImageFingerprintMode::Commit
        } else {
            ImageFingerprintMode::ContextDigest
        } as i32),
        context_digest: spec.context_digest.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_image_fields_resolve_before_fingerprinting() {
        let resolved = spec_from_wire(&DockerfileImageSpec::default()).unwrap();
        assert_eq!(resolved, ImageSpec::default());
        assert_eq!(spec_from_wire(&spec_to_wire(&resolved)).unwrap(), resolved);
        assert!(spec_from_wire(&DockerfileImageSpec {
            platform: Some(String::new()),
            ..Default::default()
        })
        .is_err());
    }

    fn fixture() -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        fs::write(
            root.path().join("Dockerfile"),
            "FROM scratch\nCOPY . /app\n",
        )
        .unwrap();
        root
    }

    fn digest(root: &Path) -> String {
        context_digest(
            root,
            &athena_core_control::image_specs::ImageSpec::default(),
            &CancellationToken::new(),
        )
        .unwrap()
    }

    #[test]
    fn fingerprint_format_is_stable_across_releases() {
        let root = fixture();
        // Pin modes so these vectors do not depend on the test process's umask.
        fs::set_permissions(
            root.path().join("Dockerfile"),
            fs::Permissions::from_mode(0o644),
        )
        .unwrap();
        assert_eq!(
            digest(root.path()),
            "fa0d65325d855a8939720d0b1b417e30b25205b5612f64ea3e7b65d5f6bba1a1"
        );
    }

    #[test]
    fn fingerprint_format_covers_ignores_binary_files_and_directory_order() {
        for reverse_creation_order in [false, true] {
            let root = fixture();
            fs::create_dir(root.path().join("scripts")).unwrap();
            fs::create_dir(root.path().join("ignored")).unwrap();
            fs::set_permissions(
                root.path().join("scripts"),
                fs::Permissions::from_mode(0o755),
            )
            .unwrap();
            let mut files: Vec<(&str, &[u8], u32)> = vec![
                ("Dockerfile", b"FROM scratch\nCOPY . /app\n", 0o644),
                (".dockerignore", b"ignored/\n", 0o644),
                ("data.bin", &[0, 255, 1, 2], 0o644),
                ("scripts/run.sh", b"#!/bin/sh\necho canonical\n", 0o755),
                ("ignored/output", b"not a build input", 0o600),
            ];
            if reverse_creation_order {
                files.reverse();
            }
            for (name, bytes, mode) in files {
                let path = root.path().join(name);
                fs::write(&path, bytes).unwrap();
                fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            }
            assert_eq!(
                digest(root.path()),
                "fc5820361a7c9e0f94729ff1539b7398b68fc38d6edd80cf10235d2d183ac308"
            );
        }
    }

    #[test]
    fn dockerignore_matches_context_root_double_star_and_last_exception() {
        let patterns = ["*.log", "**/cache/", "!src/cache/keep.log"]
            .into_iter()
            .map(compile_dockerignore_pattern)
            .collect::<ApplicationResult<Vec<_>>>()
            .unwrap();
        assert!(dockerignore_ignored("root.log", &patterns));
        assert!(!dockerignore_ignored("nested/root.log", &patterns));
        assert!(dockerignore_ignored("src/cache/data.bin", &patterns));
        assert!(dockerignore_ignored("cache/data.bin", &patterns));
        assert!(!dockerignore_ignored("src/cache/keep.log", &patterns));
    }

    #[test]
    fn fingerprint_includes_gitignored_hidden_and_runtime_files() {
        let root = fixture();
        fs::write(root.path().join(".gitignore"), "generated.bin\n").unwrap();
        for name in ["generated.bin", ".hidden", "build/output"] {
            let path = root.path().join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            let before = digest(root.path());
            fs::write(&path, "new input").unwrap();
            assert_ne!(digest(root.path()), before, "Docker can read {name}");
        }
    }

    #[test]
    fn dockerfile_specific_ignores_override_context_ignores() {
        let root = fixture();
        fs::write(root.path().join(".dockerignore"), "one\n").unwrap();
        fs::write(root.path().join("Dockerfile.dockerignore"), "two\n").unwrap();
        fs::write(root.path().join("one"), "1").unwrap();
        fs::write(root.path().join("two"), "2").unwrap();
        let before = digest(root.path());
        fs::write(root.path().join("two"), "changed excluded input").unwrap();
        assert_eq!(digest(root.path()), before);
        fs::write(root.path().join("one"), "changed included input").unwrap();
        assert_ne!(digest(root.path()), before);
    }

    #[test]
    fn fingerprint_tracks_permissions_and_link_targets_without_following_links() {
        let root = fixture();
        let script = root.path().join("script");
        fs::write(&script, "echo hello\n").unwrap();
        fs::set_permissions(&script, fs::Permissions::from_mode(0o644)).unwrap();
        let before = digest(root.path());
        fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).unwrap();
        assert_ne!(digest(root.path()), before);
        let link = root.path().join("external");
        std::os::unix::fs::symlink("/missing/one", &link).unwrap();
        let before = digest(root.path());
        fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink("/missing/two", &link).unwrap();
        assert_ne!(digest(root.path()), before);
    }
}
