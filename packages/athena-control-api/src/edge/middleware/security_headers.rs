//! Security headers for the public edge.
//!
//! Headers are only added when absent so Caddy can set an authoritative value.
//! HSTS is set only when the request itself arrived over TLS; Caddy normally
//! terminates TLS and owns that header in production.

use axum::{
    body::Body,
    extract::State,
    http::{HeaderValue, Request, Response},
    middleware::Next,
};

const CORE_CONTENT_SECURITY_POLICY_PREFIX: &str = "default-src 'self'; \
script-src 'self' 'unsafe-inline'; \
style-src 'self' 'unsafe-inline' https://fonts.googleapis.com; \
font-src 'self' https://fonts.gstatic.com; \
img-src 'self' data: blob: https:";

pub fn core_content_security_policy(inspector_origin: &str) -> String {
    // The trusted parent downloads server-authorized artifact URLs from managed
    // GCS and user-configured HTTP(S) storage endpoints, then transfers the bytes
    // over the bridge. HTTP supports local/Core storage; browser mixed-content
    // rules still apply. Inspector frames keep their separate self-only policy.
    format!(
        "{CORE_CONTENT_SECURITY_POLICY_PREFIX}; \
connect-src 'self' http: https: wss: ws: {inspector_origin}; \
frame-src 'self' blob: {inspector_origin}; frame-ancestors 'self'; \
object-src 'none'; base-uri 'none'; form-action 'self'"
    )
}

pub fn inspector_content_security_policy(frontend_url: &str) -> String {
    let parsed = url::Url::parse(frontend_url).expect("validated frontend URL");
    let frontend_origin = parsed.origin().ascii_serialization();
    format!(
        "default-src 'none'; script-src 'self' 'unsafe-inline'; \
style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; \
font-src 'self' data:; media-src 'self' data: blob:; connect-src 'self'; \
frame-ancestors {frontend_origin}; object-src 'none'; base-uri 'none'; form-action 'none'"
    )
}

pub async fn security_headers_middleware(
    State(content_security_policy): State<String>,
    req: Request<Body>,
    next: Next,
) -> Response<Body> {
    let is_https = req
        .uri()
        .scheme_str()
        .is_some_and(|scheme| scheme == "https");
    let mut response = next.run(req).await;
    let headers = response.headers_mut();

    set_default(headers, "x-content-type-options", "nosniff");
    // Disable the obsolete auditor: legacy implementations could introduce
    // XSS behavior that a modern Content Security Policy prevents.
    set_default(headers, "x-xss-protection", "0");
    set_default(
        headers,
        "referrer-policy",
        "strict-origin-when-cross-origin",
    );
    set_default(
        headers,
        "permissions-policy",
        "camera=(), microphone=(), geolocation=()",
    );
    if let Ok(value) = HeaderValue::from_str(&content_security_policy) {
        if !headers.contains_key("content-security-policy") {
            headers.insert("content-security-policy", value);
        }
    }
    if is_https {
        set_default(
            headers,
            "strict-transport-security",
            "max-age=63072000; includeSubDomains; preload",
        );
    }
    response
}

fn set_default(headers: &mut axum::http::HeaderMap, name: &'static str, value: &'static str) {
    if !headers.contains_key(name) {
        headers.insert(name, HeaderValue::from_static(value));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_has_no_unowned_script_origin() {
        assert_eq!(
            core_content_security_policy("https://inspectors.example.test"),
            "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' \
             'unsafe-inline' https://fonts.googleapis.com; font-src 'self' \
             https://fonts.gstatic.com; img-src 'self' data: blob: https:; connect-src \
             'self' http: https: wss: ws: https://inspectors.example.test; frame-src 'self' blob: https://inspectors.example.test; \
             frame-ancestors 'self'; object-src 'none'; base-uri \
             'none'; form-action 'self'"
        );
    }

    #[test]
    fn inspector_policy_allows_only_packaged_resources_and_the_parent_app() {
        assert_eq!(
            inspector_content_security_policy("https://app.example.test/product"),
            "default-src 'none'; script-src 'self' 'unsafe-inline'; style-src 'self' \
             'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; \
             media-src 'self' data: blob:; connect-src 'self'; frame-ancestors \
             https://app.example.test; object-src 'none'; base-uri 'none'; form-action 'none'"
        );
    }
}
