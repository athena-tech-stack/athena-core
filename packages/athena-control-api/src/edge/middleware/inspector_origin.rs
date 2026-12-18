//! Enforce the dedicated untrusted-inspector origin at the HTTP edge.

use axum::{
    body::Body,
    extract::State,
    http::{header::HOST, HeaderValue, Request, StatusCode},
    middleware::Next,
    response::{IntoResponse, Response},
};

#[derive(Debug, Clone)]
pub struct InspectorOriginBoundary {
    authority: String,
    content_security_policy: HeaderValue,
}

impl InspectorOriginBoundary {
    pub fn new(origin: &str, content_security_policy: &str) -> Self {
        let parsed = url::Url::parse(origin).expect("validated inspector origin");
        Self {
            authority: parsed[url::Position::BeforeHost..url::Position::AfterPort].to_string(),
            content_security_policy: HeaderValue::from_str(content_security_policy)
                .expect("validated inspector content security policy"),
        }
    }
}

fn inspector_asset_path(path: &str) -> bool {
    let mut parts = path.trim_start_matches('/').split('/');
    matches!(parts.next(), Some("api"))
        && matches!(parts.next(), Some("attachments"))
        && parts
            .next()
            .is_some_and(|value| uuid::Uuid::parse_str(value).is_ok())
        && matches!(parts.next(), Some("inspector"))
        && parts.next().is_some_and(|value| !value.is_empty())
        && parts.next().is_some()
}

pub async fn inspector_origin_boundary_middleware(
    State(boundary): State<InspectorOriginBoundary>,
    req: Request<Body>,
    next: Next,
) -> Response {
    let request_authority = req
        .uri()
        .authority()
        .map(|authority| authority.as_str())
        .or_else(|| {
            req.headers()
                .get(HOST)
                .and_then(|value| value.to_str().ok())
        });
    let on_inspector_origin = request_authority
        .is_some_and(|authority| authority.eq_ignore_ascii_case(&boundary.authority));
    let is_inspector_asset = inspector_asset_path(req.uri().path());

    let mut response = if on_inspector_origin != is_inspector_asset {
        StatusCode::NOT_FOUND.into_response()
    } else {
        next.run(req).await
    };
    if on_inspector_origin {
        response.headers_mut().insert(
            axum::http::header::CONTENT_SECURITY_POLICY,
            boundary.content_security_policy,
        );
        response.headers_mut().insert(
            axum::http::header::REFERRER_POLICY,
            HeaderValue::from_static("no-referrer"),
        );
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use tower::ServiceExt;

    fn app() -> Router {
        Router::new()
            .fallback(|| async { "ok" })
            .layer(axum::middleware::from_fn_with_state(
                InspectorOriginBoundary::new(
                    "https://inspectors.example.test",
                    "default-src 'none'",
                ),
                inspector_origin_boundary_middleware,
            ))
    }

    async fn status(host: &str, path: &str) -> StatusCode {
        app()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header(HOST, host)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    #[tokio::test]
    async fn asset_routes_exist_only_on_the_inspector_origin() {
        let asset =
            "/api/attachments/00000000-0000-0000-0000-000000000000/inspector/chart/dist/index.html";
        assert_eq!(
            status("inspectors.example.test", asset).await,
            StatusCode::OK
        );
        assert_eq!(
            status("app.example.test", asset).await,
            StatusCode::NOT_FOUND
        );
        for path in [
            "/health/ready",
            "/api/runs",
            "/mcp",
            "/.well-known/oauth-authorization-server",
            "/athena.run.v1.RunService/GetRun",
        ] {
            assert_eq!(
                status("inspectors.example.test", path).await,
                StatusCode::NOT_FOUND
            );
            assert_eq!(status("app.example.test", path).await, StatusCode::OK);
        }
    }

    #[tokio::test]
    async fn inspector_origin_always_gets_its_restrictive_policy() {
        let asset =
            "/api/attachments/00000000-0000-0000-0000-000000000000/inspector/chart/dist/index.html";
        let response = app()
            .oneshot(
                Request::builder()
                    .uri(asset)
                    .header(HOST, "inspectors.example.test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CONTENT_SECURITY_POLICY),
            Some(&HeaderValue::from_static("default-src 'none'"))
        );

        let rejected = app()
            .oneshot(
                Request::builder()
                    .uri("/api/runs")
                    .header(HOST, "inspectors.example.test")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(rejected.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            rejected
                .headers()
                .get(axum::http::header::CONTENT_SECURITY_POLICY),
            Some(&HeaderValue::from_static("default-src 'none'"))
        );
        assert_eq!(
            rejected.headers().get(axum::http::header::REFERRER_POLICY),
            Some(&HeaderValue::from_static("no-referrer"))
        );
    }

    #[tokio::test]
    async fn recognizes_http2_authority_without_a_host_header() {
        let asset =
            "/api/attachments/00000000-0000-0000-0000-000000000000/inspector/chart/dist/index.html";
        let response = app()
            .oneshot(
                Request::builder()
                    .version(axum::http::Version::HTTP_2)
                    .uri(format!("https://inspectors.example.test{asset}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }
}
