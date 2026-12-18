//! Canonical middleware stack for the public edge.

pub(crate) mod client_ip;
pub mod host_header;
pub mod inspector_origin;
pub(crate) mod metrics;
pub mod request_id;
pub mod request_size;
pub mod security_headers;

use axum::extract::DefaultBodyLimit;
use axum::http::{HeaderName, HeaderValue, Method};
use axum::Router;
use std::sync::Arc;
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::auth::AuthConfig;
use client_ip::TrustedProxies;

#[derive(Debug, Clone)]
pub struct EdgeMiddlewareConfig {
    pub cors_origins: Vec<String>,
    pub content_security_policy: String,
    pub trusted_proxies: Vec<String>,
    pub auth: AuthConfig,
    pub static_dir: std::path::PathBuf,
    pub gcp_project_id: Option<String>,
    pub inspector_origin: String,
    pub frontend_origin: String,
    pub inspector_content_security_policy: String,
}

impl EdgeMiddlewareConfig {
    pub fn from_core_config(config: &crate::config::CoreConfig) -> Self {
        Self {
            cors_origins: config.cors_origins.clone(),
            content_security_policy: security_headers::core_content_security_policy(
                &config.inspector_origin,
            ),
            trusted_proxies: config.trusted_proxies.clone(),
            auth: config.auth.clone(),
            static_dir: config.static_dir.clone(),
            gcp_project_id: config.gcp_project_id.clone(),
            inspector_origin: config.inspector_origin.clone(),
            frontend_origin: url::Url::parse(&config.frontend_url)
                .expect("validated frontend URL")
                .origin()
                .ascii_serialization(),
            inspector_content_security_policy: security_headers::inspector_content_security_policy(
                &config.frontend_url,
            ),
        }
    }
}

/// Apply the full edge middleware stack. Tower's last layer is outermost, so
/// host-header validation is applied last.
pub fn apply(router: Router, config: &EdgeMiddlewareConfig) -> Router {
    let trusted_proxies = Arc::new(TrustedProxies::parse(&config.trusted_proxies));

    router
        // Match the edge Content-Length contract for JSON/form extractors;
        // Axum otherwise rejects bodies above its 2 MiB default first.
        .layer(DefaultBodyLimit::max(
            request_size::MAX_REQUEST_BODY_SIZE as usize,
        ))
        // Innermost: trusted client identity for route audit records.
        .layer(axum::middleware::from_fn_with_state(
            trusted_proxies,
            client_ip::client_ip_middleware,
        ))
        .layer(axum::middleware::from_fn(
            request_size::request_size_middleware,
        ))
        .layer(cors_layer(&config.cors_origins, &config.frontend_origin))
        .layer(axum::middleware::from_fn_with_state(
            config.content_security_policy.clone(),
            security_headers::security_headers_middleware,
        ))
        .layer(axum::middleware::from_fn(metrics::http_metrics_middleware))
        .layer(axum::middleware::from_fn_with_state(
            request_id::RequestLoggingConfig::new(
                config.auth.clone(),
                config.gcp_project_id.clone(),
            ),
            request_id::request_id_middleware,
        ))
        // Inspector assets exist only on their configured untrusted origin;
        // that origin exposes no control-plane or SPA surface.
        .layer(axum::middleware::from_fn_with_state(
            inspector_origin::InspectorOriginBoundary::new(
                &config.inspector_origin,
                &config.inspector_content_security_policy,
            ),
            inspector_origin::inspector_origin_boundary_middleware,
        ))
        // Outermost: reject malformed authority before anything derives URLs.
        .layer(axum::middleware::from_fn(
            host_header::host_header_middleware,
        ))
}

fn is_inspector_grant_renewal_path(path: &str) -> bool {
    let mut parts = path.split('/');
    matches!(parts.next(), Some(""))
        && matches!(parts.next(), Some("api"))
        && matches!(parts.next(), Some("attachments"))
        && parts
            .next()
            .is_some_and(|part| uuid::Uuid::parse_str(part).is_ok())
        && matches!(parts.next(), Some("inspector"))
        && parts.next().is_some_and(|part| !part.is_empty())
        && matches!(parts.next(), Some("__grant"))
        && parts.next().is_none()
}

fn cors_layer(origins: &[String], frontend_origin: &str) -> CorsLayer {
    // Credentials mode requires explicit origins rather than a wildcard.
    let allowed: Vec<HeaderValue> = origins
        .iter()
        .filter_map(|origin| HeaderValue::from_str(origin).ok())
        .collect();
    let frontend_origin =
        HeaderValue::from_str(frontend_origin).expect("validated frontend origin");
    CorsLayer::new()
        .allow_origin(AllowOrigin::predicate(move |origin, request| {
            allowed.contains(origin)
                || (origin == frontend_origin
                    && is_inspector_grant_renewal_path(request.uri.path()))
        }))
        .allow_credentials(true)
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([
            HeaderName::from_static("authorization"),
            HeaderName::from_static("content-type"),
            HeaderName::from_static("accept"),
            HeaderName::from_static("mcp-protocol-version"),
            HeaderName::from_static("mcp-method"),
            HeaderName::from_static("mcp-name"),
            HeaderName::from_static("x-request-id"),
            HeaderName::from_static("x-admin-key"),
            HeaderName::from_static("x-grpc-web"),
            HeaderName::from_static("x-user-agent"),
            HeaderName::from_static("grpc-timeout"),
            HeaderName::from_static("x-athena-dispatch-id"),
            HeaderName::from_static("x-athena-execution-attempt-id"),
            HeaderName::from_static("x-athena-compute-endpoint-id"),
            HeaderName::from_static("x-athena-compute-endpoint-backend-id"),
        ])
        .expose_headers([
            HeaderName::from_static("grpc-status"),
            HeaderName::from_static("grpc-message"),
            HeaderName::from_static("grpc-status-details-bin"),
            HeaderName::from_static("retry-after"),
            HeaderName::from_static("www-authenticate"),
        ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::routing::{get, post};
    use axum::Json;
    use tower::ServiceExt;

    fn test_config() -> EdgeMiddlewareConfig {
        EdgeMiddlewareConfig {
            cors_origins: vec!["http://localhost:5173".to_string()],
            content_security_policy: security_headers::core_content_security_policy(
                "http://localhost:8000",
            ),
            trusted_proxies: vec!["127.0.0.1".to_string()],
            auth: AuthConfig {
                secret_key: "test-secret".to_string(),
                algorithm: jsonwebtoken::Algorithm::HS256,
                secure_cookies: false,
                ..AuthConfig::default()
            },
            static_dir: "/app/static".into(),
            gcp_project_id: None,
            inspector_origin: "http://localhost:8000".to_string(),
            frontend_origin: "http://localhost:3000".to_string(),
            inspector_content_security_policy: security_headers::inspector_content_security_policy(
                "http://localhost:3000",
            ),
        }
    }

    fn stacked_app() -> Router {
        let router = Router::new()
            .route("/api/ok", get(|| async { "ok" }))
            .route("/health/live", get(|| async { "live" }))
            .route(
                "/api/panic",
                get(|| async {
                    panic!("request panic");
                    #[allow(unreachable_code)]
                    "never"
                }),
            )
            .route("/mcp", post(|| async { "mcp" }))
            .route(
                "/api/json",
                post(|Json(payload): Json<serde_json::Value>| async move { Json(payload) }),
            )
            .route(
                "/api/attachments/:attachment_id/inspector/:name/__grant",
                post(|| async { StatusCode::NO_CONTENT }),
            );
        apply(router, &test_config())
    }

    async fn send(app: Router, req: Request<Body>) -> axum::http::Response<Body> {
        app.oneshot(req).await.expect("request completes")
    }

    fn ok_request() -> Request<Body> {
        Request::builder()
            .uri("/api/ok")
            .header("host", "127.0.0.1:8000")
            .body(Body::empty())
            .expect("request")
    }

    #[tokio::test]
    async fn happy_path_gets_request_id_and_security_headers() {
        let response = send(stacked_app(), ok_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let headers = response.headers();
        assert!(headers.contains_key("x-request-id"));
        assert_eq!(headers.get("x-content-type-options").unwrap(), "nosniff");
        assert_eq!(headers.get("x-xss-protection").unwrap(), "0");
        assert_eq!(
            headers.get("referrer-policy").unwrap(),
            "strict-origin-when-cross-origin"
        );
        assert_eq!(
            headers.get("permissions-policy").unwrap(),
            "camera=(), microphone=(), geolocation=()"
        );
        assert!(headers.contains_key("content-security-policy"));
        // No TLS at the edge: HSTS stays with Caddy, matching Python.
        assert!(!headers.contains_key("strict-transport-security"));
    }

    #[tokio::test]
    async fn inspector_grant_renewal_allows_only_the_configured_frontend_origin() {
        let grant_path = format!(
            "/api/attachments/{}/inspector/chart/__grant",
            uuid::Uuid::nil()
        );
        let preflight = |path: &str, origin: &str| {
            Request::builder()
                .method("OPTIONS")
                .uri(path)
                .header("host", "localhost:8000")
                .header("origin", origin)
                .header("access-control-request-method", "POST")
                .header("access-control-request-headers", "content-type")
                .body(Body::empty())
                .expect("preflight")
        };
        let allowed = send(
            stacked_app(),
            preflight(&grant_path, "http://localhost:3000"),
        )
        .await;
        assert_eq!(allowed.status(), StatusCode::OK);
        assert_eq!(
            allowed
                .headers()
                .get("access-control-allow-origin")
                .unwrap(),
            "http://localhost:3000"
        );
        assert_eq!(
            allowed
                .headers()
                .get("access-control-allow-credentials")
                .unwrap(),
            "true"
        );
        let renewal = send(
            stacked_app(),
            Request::builder()
                .method("POST")
                .uri(&grant_path)
                .header("host", "localhost:8000")
                .header("origin", "http://localhost:3000")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"grant":"fresh"}"#))
                .expect("renewal"),
        )
        .await;
        assert_eq!(renewal.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            renewal
                .headers()
                .get("access-control-allow-origin")
                .unwrap(),
            "http://localhost:3000"
        );

        let unrelated = send(
            stacked_app(),
            preflight("/api/json", "http://localhost:3000"),
        )
        .await;
        assert!(unrelated
            .headers()
            .get("access-control-allow-origin")
            .is_none());
        let untrusted = send(
            stacked_app(),
            preflight(&grant_path, "http://untrusted.test"),
        )
        .await;
        assert!(untrusted
            .headers()
            .get("access-control-allow-origin")
            .is_none());
    }

    #[tokio::test]
    async fn incoming_request_id_is_echoed() {
        let request = Request::builder()
            .uri("/api/ok")
            .header("host", "127.0.0.1:8000")
            .header("x-request-id", "req-abc-123")
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(
            response.headers().get("x-request-id").unwrap(),
            "req-abc-123"
        );
    }

    #[tokio::test]
    async fn handler_panics_are_contained_as_correlated_500s() {
        let request = Request::builder()
            .uri("/api/panic")
            .header("host", "127.0.0.1:8000")
            .header("x-request-id", "panic-request")
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            response.headers().get("x-request-id").unwrap(),
            "panic-request"
        );
    }

    #[tokio::test]
    async fn invalid_host_is_rejected_400_plaintext() {
        let request = Request::builder()
            .uri("/api/ok")
            .header("host", "evil.com/path")
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("body");
        assert_eq!(&body[..], b"Invalid Host header");
    }

    #[tokio::test]
    async fn http2_authority_is_accepted_without_a_host_header() {
        let request = Request::builder()
            .version(axum::http::Version::HTTP_2)
            .uri("http://athena-api-0:8000/api/ok")
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn conflicting_http2_authority_and_host_are_rejected() {
        let request = Request::builder()
            .version(axum::http::Version::HTTP_2)
            .uri("http://athena-api-0:8000/api/ok")
            .header("host", "athena-api-1:8000")
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn public_edge_serves_http2_prior_knowledge() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind public edge");
        let address = listener.local_addr().expect("public edge address");
        let server = tokio::spawn(async move {
            axum::serve(listener, stacked_app())
                .await
                .expect("serve public edge");
        });
        let response = reqwest::Client::builder()
            .http2_prior_knowledge()
            .build()
            .expect("HTTP/2 client")
            .get(format!("http://{address}/api/ok"))
            .send()
            .await
            .expect("HTTP/2 request");
        server.abort();

        assert_eq!(response.version(), reqwest::Version::HTTP_2);
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn oversized_content_length_is_413() {
        let request = Request::builder()
            .method("POST")
            .uri("/api/ok")
            .header("host", "127.0.0.1:8000")
            .header("content-length", (11 * 1024 * 1024).to_string())
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }

    #[tokio::test]
    async fn json_extractors_accept_bodies_above_axums_default_limit() {
        let body = serde_json::to_vec(&serde_json::json!({
            "payload": "x".repeat(3 * 1024 * 1024),
        }))
        .unwrap();
        let request = Request::builder()
            .method("POST")
            .uri("/api/json")
            .header("host", "127.0.0.1:8000")
            .header("content-type", "application/json")
            .header("content-length", body.len().to_string())
            .body(Body::from(body))
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn chunked_without_length_is_411_except_mcp() {
        let request = Request::builder()
            .method("POST")
            .uri("/api/ok")
            .header("host", "127.0.0.1:8000")
            .header("transfer-encoding", "chunked")
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::LENGTH_REQUIRED);

        let stream_request = Request::builder()
            .method("POST")
            .uri("/mcp")
            .header("host", "127.0.0.1:8000")
            .header("transfer-encoding", "chunked")
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), stream_request).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn request_volume_is_not_an_application_quota() {
        let app = stacked_app();
        for _ in 0..=300 {
            let response = send(app.clone(), ok_request()).await;
            assert_eq!(response.status(), StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn client_ip_reaches_route_audit_extractors() {
        use axum::extract::{ConnectInfo, Extension};
        use client_ip::ClientIp;
        use std::net::SocketAddr;

        let app = apply(
            Router::new().route(
                "/api/audit-ip",
                get(|Extension(ClientIp(ip)): Extension<ClientIp>| async { ip }),
            ),
            &test_config(),
        );
        for (peer, expected) in [
            ("127.0.0.1:8000", "203.0.113.8"),
            ("192.0.2.1:8000", "192.0.2.1"),
        ] {
            let mut request = Request::builder()
                .uri("/api/audit-ip")
                .header("host", "127.0.0.1:8000")
                .header("x-forwarded-for", "203.0.113.8")
                .body(Body::empty())
                .unwrap();
            request
                .extensions_mut()
                .insert(ConnectInfo(peer.parse::<SocketAddr>().unwrap()));
            let response = send(app.clone(), request).await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = axum::body::to_bytes(response.into_body(), 1024)
                .await
                .unwrap();
            assert_eq!(body.as_ref(), expected.as_bytes());
        }
    }

    #[tokio::test]
    async fn cors_preflight_is_answered_at_the_edge() {
        let request = Request::builder()
            .method("OPTIONS")
            .uri("/api/ok")
            .header("host", "127.0.0.1:8000")
            .header("origin", "http://localhost:5173")
            .header("access-control-request-method", "POST")
            .header(
                "access-control-request-headers",
                "authorization,x-grpc-web,grpc-timeout,x-athena-dispatch-id,x-athena-execution-attempt-id,x-athena-compute-endpoint-id,x-athena-compute-endpoint-backend-id",
            )
            .body(Body::empty())
            .expect("request");
        let response = send(stacked_app(), request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let headers = response.headers();
        assert_eq!(
            headers.get("access-control-allow-origin").unwrap(),
            "http://localhost:5173"
        );
        assert_eq!(
            headers.get("access-control-allow-credentials").unwrap(),
            "true"
        );
        let allowed_headers = headers
            .get("access-control-allow-headers")
            .expect("allowed headers")
            .to_str()
            .expect("text");
        assert!(allowed_headers.contains("x-grpc-web"));
        assert!(allowed_headers.contains("x-athena-dispatch-id"));
    }
}
