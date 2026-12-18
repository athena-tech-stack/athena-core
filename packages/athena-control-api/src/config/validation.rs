use super::ConfigError;

#[derive(Clone, Copy)]
pub(super) enum HttpUrlShape {
    BaseUrl,
    Origin,
}

pub(super) fn canonical_http_url(
    name: &str,
    value: &str,
    require_https: bool,
    shape: HttpUrlShape,
) -> Result<String, ConfigError> {
    let contract = if matches!(shape, HttpUrlShape::BaseUrl) {
        "an absolute HTTP(S) URL"
    } else {
        "an absolute HTTP(S) origin"
    };
    let parsed = url::Url::parse(value)
        .map_err(|_| ConfigError::InvalidConfiguration(format!("{name} must be {contract}")))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(ConfigError::InvalidConfiguration(format!(
            "{name} must be {contract}"
        )));
    }
    if !parsed.username().is_empty()
        || parsed.password().is_some()
        || (matches!(shape, HttpUrlShape::Origin) && parsed.path() != "/")
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        let requirement = if matches!(shape, HttpUrlShape::BaseUrl) {
            "must not contain credentials, a query, or a fragment"
        } else {
            "must contain only an HTTP(S) scheme, host, and optional port"
        };
        return Err(ConfigError::InvalidConfiguration(format!(
            "{name} {requirement}"
        )));
    }
    if require_https && parsed.scheme() != "https" {
        return Err(ConfigError::InvalidConfiguration(format!(
            "{name} must use HTTPS"
        )));
    }
    Ok(match shape {
        HttpUrlShape::Origin => parsed.origin().ascii_serialization(),
        HttpUrlShape::BaseUrl => parsed.to_string().trim_end_matches('/').to_string(),
    })
}

pub(super) fn is_same_site(left: &url::Url, right: &url::Url) -> bool {
    if left.scheme() != right.scheme() {
        return false;
    }

    match (left.host(), right.host()) {
        (Some(url::Host::Domain(left)), Some(url::Host::Domain(right))) => {
            if left == right {
                return true;
            }
            matches!(
                (psl::domain_str(left), psl::domain_str(right)),
                (Some(left_site), Some(right_site)) if left_site == right_site
            )
        }
        (Some(left), Some(right)) => left == right,
        _ => false,
    }
}
