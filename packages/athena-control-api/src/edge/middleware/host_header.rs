//! HTTP authority validation for the public edge.
//!
//! Runs outermost so malformed, duplicated, or conflicting HTTP/1 Host and
//! HTTP/2 `:authority` values are rejected before any downstream component
//! derives a URL or security scope from them.

use axum::{
    body::Body,
    http::{header::HOST, Request, Response, StatusCode},
    middleware::Next,
    response::IntoResponse,
};

pub async fn host_header_middleware(req: Request<Body>, next: Next) -> Response<Body> {
    if !request_has_valid_authority(&req) {
        return (
            StatusCode::BAD_REQUEST,
            [("content-type", "text/plain; charset=utf-8")],
            "Invalid Host header",
        )
            .into_response();
    }
    next.run(req).await
}

fn request_has_valid_authority(req: &Request<Body>) -> bool {
    let hosts: Vec<&str> = req
        .headers()
        .get_all(HOST)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .collect();
    let host_header_count = req.headers().get_all(HOST).iter().count();
    let uri_authority = req.uri().authority().map(|authority| authority.as_str());
    match (
        req.version(),
        uri_authority,
        host_header_count,
        hosts.as_slice(),
    ) {
        // HTTP/2 carries the canonical authority in `:authority`; Hyper exposes
        // it through the request URI and does not synthesize a Host header.
        (axum::http::Version::HTTP_2, Some(authority), 0, []) => is_valid_host_header(authority),
        // If both forms are present they must describe the same authority.
        (_, Some(authority), 1, [host]) => {
            is_valid_host_header(authority)
                && is_valid_host_header(host)
                && authority.eq_ignore_ascii_case(host)
        }
        // HTTP/1.1 origin-form requests carry authority in Host.
        (_, None, 1, [host]) => is_valid_host_header(host),
        _ => false,
    }
}

fn is_valid_host_header(value: &str) -> bool {
    let host = value.trim();
    if host.is_empty() || host.chars().any(is_invalid_host_char) {
        return false;
    }

    // Bracketed IPv6 literal, optionally with a port.
    if let Some(rest) = host.strip_prefix('[') {
        let Some(closing) = rest.find(']') else {
            return false;
        };
        if closing == 0 {
            return false;
        }
        let after = &rest[closing + 1..];
        if after.is_empty() {
            return true;
        }
        let Some(port) = after.strip_prefix(':') else {
            return false;
        };
        return is_valid_port(port);
    }

    let hostname = if let Some((name, port)) = host.rsplit_once(':') {
        if name.is_empty() || !is_valid_port(port) {
            return false;
        }
        name
    } else {
        host
    };

    let hostname = hostname.trim_end_matches('.');
    !hostname.is_empty()
        && hostname
            .chars()
            .all(|c| c.is_ascii() && (c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')))
}

fn is_invalid_host_char(c: char) -> bool {
    matches!(
        c,
        '\x00'..='\x1f' | '\x7f' | '/' | '\\' | '?' | '#' | '@' | ','
    )
}

fn is_valid_port(port: &str) -> bool {
    !port.is_empty()
        && port.chars().all(|c| c.is_ascii_digit())
        && port.parse::<u32>().is_ok_and(|value| value <= 65535)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_http2_authority_without_host_header() {
        let request = Request::builder()
            .version(axum::http::Version::HTTP_2)
            .uri("http://api.example.test/athena.runtime.endpoint.v1.EndpointGatewayService/EndpointSession")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            request
                .uri()
                .authority()
                .map(|authority| authority.as_str()),
            Some("api.example.test")
        );
        assert!(!request.headers().contains_key(HOST));
        assert!(request_has_valid_authority(&request));
    }

    #[test]
    fn rejects_http11_absolute_form_without_host_header() {
        let request = Request::builder()
            .version(axum::http::Version::HTTP_11)
            .uri("http://api.example.test/api/labs")
            .body(Body::empty())
            .unwrap();
        assert!(!request_has_valid_authority(&request));
    }

    #[test]
    fn rejects_conflicting_http2_authority_and_host_header() {
        let request = Request::builder()
            .uri("http://api.example.test/athena.runtime.endpoint.v1.EndpointGatewayService/EndpointSession")
            .header(HOST, "attacker.example.test")
            .body(Body::empty())
            .unwrap();
        assert!(!request_has_valid_authority(&request));
    }

    #[test]
    fn accepts_common_hosts() {
        for host in [
            "localhost",
            "localhost:8000",
            "api.buildathena.dev",
            "127.0.0.1:8000",
            "[::1]",
            "[::1]:8000",
            "host_name.internal",
            "trailing.dot.",
        ] {
            assert!(is_valid_host_header(host), "{host} should be valid");
        }
    }

    #[test]
    fn rejects_malformed_hosts() {
        for host in [
            "",
            " ",
            "evil.com/path",
            "evil.com\\path",
            "evil.com?q",
            "evil.com#f",
            "user@evil.com",
            "a,b",
            "host:notaport",
            "host:99999",
            ":8000",
            "[]:8000",
            "[::1]8000",
            "bad\x01host",
            "münchen.de",
        ] {
            assert!(!is_valid_host_header(host), "{host} should be invalid");
        }
    }
}
