//! Canonical durable repo identity used by authoring-context `repo_id` columns
//! and cache keys. Core control owns this normalization because its output is
//! persisted as product identity; storage transports must not define it.
//! The normalization corpus below preserves the established identity spellings.

pub const REPOSITORY_IDENTITY_MISMATCH_ERROR_CODE: &str = "repository_identity_mismatch";
pub const REPOSITORY_PUSH_IDENTITY_MISMATCH_ERROR_CODE: &str = "repository_push_identity_mismatch";

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CanonicalBranchNameError {
    #[error("branch name must be non-empty")]
    Empty,
    #[error("branch name contains an ambiguous display prefix")]
    AmbiguousDisplayPrefix,
    #[error("branch name is not a valid Git branch")]
    Invalid,
    #[error("known remote name must be non-empty and trimmed")]
    InvalidRemote,
}

/// Canonicalize one mutable Git branch identity.
///
/// Git branch case is identity and is therefore preserved. `refs/heads/` is a
/// ref spelling rather than part of the branch. A remote prefix is stripped
/// only when the caller knows that exact remote name; arbitrary first path
/// segments such as `feature/` are never interpreted as remotes.
pub fn canonicalize_branch_name(
    raw: &str,
    known_remote_name: Option<&str>,
) -> Result<String, CanonicalBranchNameError> {
    let remote_name = known_remote_name
        .map(|remote| {
            let trimmed = remote.trim();
            if trimmed.is_empty() || trimmed != remote {
                Err(CanonicalBranchNameError::InvalidRemote)
            } else {
                Ok(trimmed)
            }
        })
        .transpose()?;

    let mut branch = raw.trim();
    if branch.is_empty() {
        return Err(CanonicalBranchNameError::Empty);
    }
    if let Some(unqualified) = branch.strip_prefix("refs/heads/") {
        branch = unqualified;
    }
    if let Some(remote_name) = remote_name {
        let remote_prefix = format!("{remote_name}/");
        if let Some(unqualified) = branch.strip_prefix(&remote_prefix) {
            branch = unqualified;
        }
        if branch.starts_with(&remote_prefix) {
            return Err(CanonicalBranchNameError::AmbiguousDisplayPrefix);
        }
    }
    if branch.is_empty() {
        return Err(CanonicalBranchNameError::Empty);
    }
    if branch.starts_with("refs/") || !is_valid_git_branch_name(branch) {
        return Err(CanonicalBranchNameError::Invalid);
    }
    Ok(branch.to_string())
}

fn is_valid_git_branch_name(branch: &str) -> bool {
    if branch == "@"
        || branch == "HEAD"
        || branch.starts_with('-')
        || branch.starts_with('/')
        || branch.ends_with('/')
        || branch.ends_with('.')
        || branch.contains("..")
        || branch.contains("//")
        || branch.contains("@{")
        || branch
            .chars()
            .any(|character| character.is_ascii_control() || " ~^:?*[\\".contains(character))
    {
        return false;
    }
    branch.split('/').all(|component| {
        !component.is_empty() && !component.starts_with('.') && !component.ends_with(".lock")
    })
}

/// Return a stable canonical repo identity for a git remote.
pub fn normalize_repo_identity(raw: &str) -> String {
    let value = raw.trim();
    if value.is_empty() {
        return String::new();
    }
    from_urlsplit(value)
        .or_else(|| from_scp_remote(value))
        .or_else(|| from_host_path(value))
        .or_else(|| from_local_path(value))
        .unwrap_or_else(|| strip_repo_suffixes(value))
}

fn strip_repo_suffixes(value: &str) -> String {
    let trimmed = value.trim().replace('\\', "/");
    let trimmed = trimmed.trim_end_matches('/');
    let trimmed = if trimmed.to_lowercase().ends_with(".git") {
        &trimmed[..trimmed.len() - 4]
    } else {
        trimmed
    };
    trimmed.trim_end_matches('/').to_string()
}

fn normalize_network_path(path: &str) -> String {
    let joined = path
        .replace('\\', "/")
        .split('/')
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("/");
    strip_repo_suffixes(&joined)
}

fn normalize_file_path(path: &str) -> String {
    let cleaned = percent_decode(path).replace('\\', "/");
    if cleaned.is_empty() {
        return String::new();
    }
    let normalized = posix_normpath(&cleaned);
    let normalized = if normalized.starts_with('/') {
        normalized
    } else {
        format!("/{}", normalized.trim_start_matches('/'))
    };
    strip_repo_suffixes(&normalized)
}

/// `posixpath.normpath` for the shapes repo URLs take (collapse `//`, resolve
/// `.` and `..`; a leading `/` is preserved).
/// Public re-export for consumers that need Python `posixpath.normpath`
/// parity outside repo identity (e.g. shared-fs prefix normalization).
pub fn posix_normpath(path: &str) -> String {
    let absolute = path.starts_with('/');
    let mut parts: Vec<&str> = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if let Some(last) = parts.last() {
                    if *last != ".." {
                        parts.pop();
                        continue;
                    }
                }
                if !absolute {
                    parts.push("..");
                }
            }
            other => parts.push(other),
        }
    }
    let joined = parts.join("/");
    if absolute {
        format!("/{joined}")
    } else if joined.is_empty() {
        ".".to_string()
    } else {
        joined
    }
}

fn percent_decode(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' && index + 2 < bytes.len() + 1 && index + 2 < bytes.len() + 1 {
            if index + 2 < bytes.len() {
                let hex = &value[index + 1..index + 3];
                if let Ok(decoded) = u8::from_str_radix(hex, 16) {
                    out.push(decoded);
                    index += 3;
                    continue;
                }
            }
            out.push(bytes[index]);
            index += 1;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

fn from_urlsplit(raw: &str) -> Option<String> {
    let url = url::Url::parse(raw).ok()?;
    let scheme = url.scheme().to_lowercase();

    if scheme == "file" {
        let location = url.host_str().unwrap_or("").trim().to_string();
        let normalized_path = normalize_file_path(url.path());
        if normalized_path.is_empty() {
            return Some(String::new());
        }
        if !location.is_empty() {
            let host = location.to_lowercase();
            return Some(format!("file/{host}{normalized_path}"));
        }
        return Some(format!("file/{}", normalized_path.trim_start_matches('/')));
    }

    let host = url.host_str().unwrap_or("").trim().to_lowercase();
    if host.is_empty() {
        return None;
    }
    let default_port: Option<u16> = match scheme.as_str() {
        "http" => Some(80),
        "https" => Some(443),
        "ssh" => Some(22),
        _ => None,
    };
    let host_label = match url.port() {
        Some(port) if Some(port) != default_port => format!("{host}:{port}"),
        _ => host,
    };
    let normalized_path = normalize_network_path(url.path());
    if normalized_path.is_empty() {
        return Some(host_label);
    }
    Some(format!("{host_label}/{normalized_path}"))
}

fn from_scp_remote(raw: &str) -> Option<String> {
    // ^(?:(user)@)?(host):(path)$ where host has no '/' or ':' and path
    // doesn't start with '\' or whitespace.
    let (before, path) = raw.split_once(':')?;
    if path.is_empty() || path.starts_with('\\') || path.starts_with(char::is_whitespace) {
        return None;
    }
    let host_part = match before.rsplit_once('@') {
        Some((user, host)) => {
            if user.is_empty() || user.contains('/') || user.contains(char::is_whitespace) {
                return None;
            }
            host
        }
        None => before,
    };
    if host_part.is_empty() || host_part.contains('/') || host_part.contains(char::is_whitespace) {
        return None;
    }
    let host = host_part.trim().to_lowercase();
    let path = normalize_network_path(path);
    if host.is_empty() || path.is_empty() {
        return None;
    }
    Some(format!("{host}/{path}"))
}

fn from_host_path(raw: &str) -> Option<String> {
    let candidate = raw.trim().replace('\\', "/");
    let (host, path) = candidate.split_once('/')?;
    let host = host.trim().to_lowercase();
    if host.is_empty() || path.is_empty() {
        return None;
    }
    if !host.contains('.') && !host.contains(':') && host != "localhost" {
        return None;
    }
    let normalized_path = normalize_network_path(path);
    if normalized_path.is_empty() {
        return None;
    }
    Some(format!("{host}/{normalized_path}"))
}

fn from_local_path(raw: &str) -> Option<String> {
    let candidate = raw.trim();
    if candidate.is_empty() {
        return Some(String::new());
    }
    let posix_candidate = candidate.replace('\\', "/");
    if !(posix_candidate.starts_with('/')
        || posix_candidate.starts_with("./")
        || posix_candidate.starts_with("../")
        || posix_candidate == "."
        || posix_candidate == "..")
    {
        return None;
    }
    let normalized_path = normalize_file_path(&posix_candidate);
    if normalized_path.is_empty() {
        return Some(String::new());
    }
    Some(format!("file/{}", normalized_path.trim_start_matches('/')))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The canonical normalization corpus: all network spellings collapse to one
    /// identity, and file remotes take the file/ prefix.
    #[test]
    fn network_variants_collapse_to_one_identity() {
        let expected = "github.com/acme/project";
        for variant in [
            "git@github.com:acme/project.git",
            "ssh://git@github.com/acme/project",
            "https://github.com/acme/project.git",
            "github.com/acme/project/",
        ] {
            assert_eq!(normalize_repo_identity(variant), expected, "{variant}");
        }
    }

    #[test]
    fn file_remote_normalizes() {
        assert_eq!(
            normalize_repo_identity("file:///srv/git/project.git"),
            "file/srv/git/project"
        );
    }

    #[test]
    fn local_paths_and_ports_and_empties() {
        assert_eq!(
            normalize_repo_identity("/srv/git/project.git"),
            "file/srv/git/project"
        );
        assert_eq!(
            normalize_repo_identity("https://git.example.com:8443/team/repo.git"),
            "git.example.com:8443/team/repo"
        );
        assert_eq!(
            normalize_repo_identity("https://github.com/acme/project"),
            "github.com/acme/project"
        );
        assert_eq!(normalize_repo_identity(""), "");
        assert_eq!(normalize_repo_identity("   "), "");
    }

    #[test]
    fn branch_ref_and_known_remote_spellings_share_one_identity() {
        for spelling in [
            "main",
            " refs/heads/main ",
            "origin/main",
            "refs/heads/origin/main",
        ] {
            assert_eq!(
                canonicalize_branch_name(spelling, Some("origin")).unwrap(),
                "main",
                "{spelling}"
            );
        }
    }

    #[test]
    fn branch_paths_and_case_are_preserved() {
        assert_eq!(
            canonicalize_branch_name("Feature/API", Some("origin")).unwrap(),
            "Feature/API"
        );
        assert_eq!(
            canonicalize_branch_name("feature/a", Some("upstream")).unwrap(),
            "feature/a"
        );
    }

    #[test]
    fn branch_normalization_fails_closed_on_invalid_or_ambiguous_values() {
        for spelling in [
            "",
            "refs/heads/",
            "refs/tags/v1",
            "refs/remotes/origin/main",
            "origin/origin/main",
            "HEAD",
            "feature//a",
            "feature/../main",
        ] {
            assert!(
                canonicalize_branch_name(spelling, Some("origin")).is_err(),
                "{spelling}"
            );
        }
    }
}
