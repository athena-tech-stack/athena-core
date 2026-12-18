/// Canonical email syntax and storage normalization shared by every public
/// registration and invitation surface.
pub fn normalize_email_address(raw: &str) -> Result<String, &'static str> {
    const INVALID_EMAIL: &str = "email must be a valid address of at most 255 characters";

    let email = raw.trim().to_lowercase();
    if email.is_empty() || email.len() > 255 || !email.is_ascii() {
        return Err(INVALID_EMAIL);
    }
    let Some((local, domain)) = email.split_once('@') else {
        return Err(INVALID_EMAIL);
    };
    if local.is_empty()
        || local.len() > 64
        || local.starts_with('.')
        || local.ends_with('.')
        || local.contains("..")
        || domain.is_empty()
        || domain.contains('@')
        || !domain.contains('.')
    {
        return Err(INVALID_EMAIL);
    }
    let local_ok = local
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || b".!#$%&'*+-/=?^_`{|}~".contains(&byte));
    let domain_ok = domain.split('.').all(|label| {
        !label.is_empty()
            && label.len() <= 63
            && !label.starts_with('-')
            && !label.ends_with('-')
            && label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    });
    if !local_ok || !domain_ok {
        return Err(INVALID_EMAIL);
    }
    Ok(email)
}

#[cfg(test)]
mod tests {
    use super::normalize_email_address;

    #[test]
    fn validates_and_normalizes_email_addresses() {
        assert_eq!(
            normalize_email_address("  Person@Example.COM ").unwrap(),
            "person@example.com"
        );
        for invalid in ["", "x@", "a@@b", "local-only", "@example.com"] {
            assert!(normalize_email_address(invalid).is_err(), "{invalid}");
        }
    }
}
