//! Exact Git reference identity at the daemon boundary.

/// Parse a branch reference reported by Git, preserving the name verbatim.
/// Shorthand and references in other namespaces are not branch identities.
pub(crate) fn branch_name(reference: &str) -> Option<&str> {
    reference
        .strip_prefix("refs/heads/")
        .filter(|name| !name.is_empty())
}
