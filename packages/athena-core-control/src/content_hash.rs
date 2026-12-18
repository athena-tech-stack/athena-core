//! Canonical identity of content-addressed bytes. Boundary normalization stays
//! with the caller; persisted and action-protocol hashes must already be canonical.

pub fn is_content_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn content_identity_requires_exact_lowercase_sha256_hex() {
        assert!(is_content_hash(&"0123456789abcdef".repeat(4)));
        for invalid in [
            String::new(),
            "a".repeat(63),
            "a".repeat(65),
            "A".repeat(64),
            "g".repeat(64),
            "é".repeat(32),
            format!(" {}", "a".repeat(64)),
            format!("{}\n", "a".repeat(64)),
        ] {
            assert!(!is_content_hash(&invalid), "{invalid:?}");
        }
    }
}
