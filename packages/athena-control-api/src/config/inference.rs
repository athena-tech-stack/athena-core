use std::collections::HashMap;

use athena_core_control::public_endpoint::is_public_host;
use reqwest::header::HeaderName;
use url::Url;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum InferenceEndpointPolicy {
    #[default]
    PublicHttps,
    PublicHttpOrHttps,
}

#[derive(Clone, Default)]
pub struct InferenceConfig {
    pub(crate) secrets: HashMap<String, String>,
    endpoint_policy: InferenceEndpointPolicy,
}

impl InferenceConfig {
    pub(super) fn new(
        endpoint_policy: InferenceEndpointPolicy,
        secrets: HashMap<String, String>,
    ) -> Self {
        Self {
            endpoint_policy,
            secrets,
        }
    }

    pub fn secret_names(&self) -> impl Iterator<Item = &String> {
        self.secrets.keys()
    }

    pub(crate) fn validate_endpoint(&self, endpoint: &str) -> Result<(), String> {
        self.endpoint_policy.validate_url(endpoint)
    }
}

impl From<HashMap<String, String>> for InferenceConfig {
    fn from(secrets: HashMap<String, String>) -> Self {
        Self {
            secrets,
            ..Self::default()
        }
    }
}

impl InferenceEndpointPolicy {
    fn validate_url(self, raw: &str) -> Result<(), String> {
        if raw.is_empty()
            || raw != raw.trim()
            || raw.contains('\\')
            || raw.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(
                "inference connection endpoint_url has an empty or ambiguous URL".to_string(),
            );
        }
        let url = Url::parse(raw).map_err(|_| {
            "inference connection endpoint_url must be an absolute HTTP(S) URL".to_string()
        })?;
        let authority = raw
            .split_once("://")
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case(url.scheme()))
            .and_then(|(_, tail)| tail.split(['/', '?', '#']).next())
            .unwrap_or_default();
        if !matches!(url.scheme(), "http" | "https") || authority.is_empty() || url.host().is_none()
        {
            return Err(
                "inference connection endpoint_url must be an absolute HTTP(S) URL".to_string(),
            );
        }
        if self == Self::PublicHttps && url.scheme() != "https" {
            return Err("inference connection endpoint_url must use HTTPS".into());
        }
        if authority.contains('@') {
            return Err(
                "inference connection endpoint_url must not contain credentials".to_string(),
            );
        }
        if url.port() == Some(0) {
            return Err("inference connection endpoint_url requires a nonzero port".into());
        }
        if url.fragment().is_some() {
            return Err(
                "inference connection endpoint_url must not contain a fragment".to_string(),
            );
        }

        if !is_public_host(url.host().expect("checked above")) {
            return Err("inference connection endpoint_url must not target a private, local, link-local, or metadata address".to_string());
        }
        Ok(())
    }
}

/// Validate the custom credential header exactly as the runtime transport
/// will construct it. Callers may trim presentation whitespace before storing
/// the name, but the resulting HTTP field name must be syntactically valid.
pub(crate) fn validate_inference_auth_header_name(raw: &str) -> Result<(), String> {
    let header = raw.trim();
    if header.is_empty() || HeaderName::from_bytes(header.as_bytes()).is_err() {
        return Err(
            "inference connection auth_header_name must be a valid HTTP header".to_string(),
        );
    }
    let name = header.to_ascii_lowercase();
    if matches!(
        name.as_str(),
        "host"
            | "connection"
            | "forwarded"
            | "expect"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "keep-alive"
            | "metadata-flavor"
            | "x-google-metadata-request"
            | "metadata"
    ) || ["proxy-", "content-", "x-forwarded-"]
        .iter()
        .any(|prefix| name.starts_with(prefix))
    {
        return Err("inference credential header is reserved for the HTTP transport".into());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{validate_inference_auth_header_name, InferenceEndpointPolicy::*};

    #[test]
    fn inference_endpoint_validator_allows_public_provider_urls() {
        assert!(PublicHttpOrHttps
            .validate_url("https://api.example.test/v1?version=1")
            .is_ok());
        assert!(PublicHttpOrHttps
            .validate_url("http://model.example.test/v1")
            .is_ok());
        assert!(PublicHttpOrHttps.validate_url("https://8.8.8.8/v1").is_ok());
        assert!(PublicHttpOrHttps
            .validate_url("https://[2606:4700:4700::1111]/v1")
            .is_ok());
    }

    #[test]
    fn inference_endpoint_validator_rejects_ssrf_targets_and_ambiguous_urls() {
        for endpoint in [
            "https:example.test",
            "https:////example.test",
            "https://@example.test/",
            "https://example.test:0/",
            "https://127.0.0.1/v1",
            "https://10.0.0.4/v1",
            "https://169.254.169.254/latest/meta-data",
            "https://[::1]/v1",
            "https://[::ffff:127.0.0.1]/",
            "https://[::ffff:a00:1]/",
            "https://100.64.0.1/",
            "https://198.18.0.1/",
            "https://[2002::1]/",
            "https://[3fff::1]/",
            "https://[fd00::1]/v1",
            "https://metadata.google.internal/computeMetadata/v1",
            "https://user:secret@example.test/v1",
            "https://api.example.test/v1#fragment",
            "api.example.test/v1",
        ] {
            assert!(
                PublicHttps.validate_url(endpoint).is_err(),
                "endpoint should be rejected: {endpoint}"
            );
        }
    }

    #[test]
    fn hosted_requires_https_and_credentials_cannot_set_transport_headers() {
        let endpoint = "http://model.example.test:8080/v1";
        assert!(PublicHttps.validate_url(endpoint).is_err());
        assert!(PublicHttpOrHttps.validate_url(endpoint).is_ok());
        for header in [
            "Host",
            "X-Forwarded-host",
            "Proxy-Authorization",
            "Content-Length",
            "Metadata-Flavor",
        ] {
            assert!(
                validate_inference_auth_header_name(header).is_err(),
                "{header}"
            );
        }
        assert!(validate_inference_auth_header_name("X-Sampler-Key").is_ok());
    }
}
