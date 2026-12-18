//! Shared lexical admission for Workflow and discovery identities.

pub fn validate_identifier(value: &str, scope: &str) -> Result<(), String> {
    let mut characters = value.chars();
    let Some(first) = characters.next() else {
        return Err(format!("{scope} must not be empty"));
    };
    if !first.is_ascii_alphabetic()
        || !characters.all(|character| character.is_ascii_alphanumeric() || character == '_')
    {
        return Err(format!(
            "{scope} must match the language-neutral identifier grammar [A-Za-z][A-Za-z0-9_]*"
        ));
    }
    Ok(())
}

/// Validate a logical Workflow node identity without treating it as a source-
/// language field name. Authored workflows and adaptive runtime calls already
/// use stable IDs such as `node-a` and `candidate:2`; only exact, normalized,
/// non-empty text is semantic here.
pub fn validate_node_id(value: &str, scope: &str) -> Result<(), String> {
    if value.is_empty() || value.trim() != value || value.contains('\0') {
        return Err(format!("{scope} must be non-empty and normalized"));
    }
    Ok(())
}

pub fn validate_discovery_key(value: &str, scope: &str) -> Result<(), String> {
    let Some((path, entrypoint)) = value.rsplit_once(':') else {
        return Err(format!(
            "{scope} must have the shape '<file_path>:<entrypoint>'"
        ));
    };
    if path.is_empty() || entrypoint.is_empty() {
        return Err(format!(
            "{scope} must have the shape '<file_path>:<entrypoint>'"
        ));
    }
    if path.trim() != path || path.contains(['\0', '\\']) {
        return Err(format!(
            "{scope} path must be a normalized POSIX repository-relative path"
        ));
    }
    if path.starts_with('/')
        || path
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return Err(format!(
            "{scope} path must be a normalized POSIX repository-relative path"
        ));
    }
    validate_identifier(entrypoint, &format!("{scope} entrypoint"))
}
