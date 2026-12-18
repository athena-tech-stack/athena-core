//! The public edge of the Rust control/API backend.
//!
//! The Rust edge is the sole edge: native routes serve every `/api` surface,
//! unmatched `/api` is an explicit 404, and everything else falls through to
//! the SPA.

mod grpc;
pub mod middleware;
pub mod spa;

use axum::{
    body::Body,
    extract::State,
    http::{HeaderValue, Request},
    middleware::Next,
    response::{IntoResponse, Response},
    Router,
};

pub use middleware::EdgeMiddlewareConfig;
pub use spa::Spa;

#[derive(Clone)]
struct EdgeFallbackState {
    spa: Spa,
}

/// Attach the fallback chain to a router of Rust-native routes: native routes
/// win, unmatched `/api` is an explicit 404, then the SPA serves everything else.
pub fn with_edge_fallback(native: Router, spa: Spa) -> Router {
    let state = EdgeFallbackState { spa };
    let fallback = Router::new()
        .fallback(edge_fallback_handler)
        .with_state(state.clone());
    // A method mismatch on a native path must resolve like an unmatched path
    // (404 for `/api`, else SPA) — never axum's bare 405.
    let method_fallback_state = state.clone();
    native
        // This layer is attached only to routes present in the fully composed
        // native router. Product-image qualification uses the marker to prove
        // the committed core/hosted inventories are actually mounted, even
        // when an unauthenticated probe is stopped by a handler extractor.
        .route_layer(axum::middleware::from_fn(mark_native_route))
        .method_not_allowed_fallback(move |req: Request<Body>| {
            let state = method_fallback_state.clone();
            async move { edge_fallback_handler(axum::extract::State(state), req).await }
        })
        .fallback_service(fallback)
}

async fn mark_native_route(req: Request<Body>, next: Next) -> Response {
    let mut response = next.run(req).await;
    response
        .headers_mut()
        .insert("x-athena-route-owner", HeaderValue::from_static("native"));
    response
}

/// The complete public edge: native routes, protocol-aware fallback, and the
/// canonical middleware stack.
pub fn edge_app(native: Router, config: &EdgeMiddlewareConfig) -> Router {
    let router = with_edge_fallback(
        native,
        Spa::with_public_origin(config.static_dir.clone(), config.frontend_origin.clone()),
    );
    middleware::apply(router, config)
}

async fn edge_fallback_handler(
    State(state): State<EdgeFallbackState>,
    req: Request<Body>,
) -> Response {
    if req
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("application/grpc"))
    {
        return grpc::grpc_failure_response(
            &req,
            crate::ApplicationError::known_from_status(
                axum::http::StatusCode::NOT_IMPLEMENTED,
                "Unimplemented",
            ),
        );
    }
    let path = req.uri().path();
    if path == "/api" || path.starts_with("/api/") {
        return crate::ApplicationError::known_missing("route_not_found", "Not Found")
            .into_response();
    }
    state.spa.respond(req).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::StatusCode;
    use axum::routing::get;
    use axum::Json;
    use serde_json::{json, Value};
    use std::fs;
    use std::net::SocketAddr;
    use tokio::net::TcpListener;
    use tower::ServiceExt;

    async fn spawn_edge() -> SocketAddr {
        let native = Router::new().route(
            "/api/native",
            get(|| async { Json(json!({ "owner": "rust" })) }),
        );
        let app = with_edge_fallback(native, Spa::disabled());
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .expect("edge serves");
        });
        addr
    }

    async fn get_json(url: &str) -> (StatusCode, Value) {
        let response = reqwest::Client::new()
            .get(url)
            .send()
            .await
            .expect("request succeeds");
        let status = StatusCode::from_u16(response.status().as_u16()).expect("status");
        let value = response.json().await.unwrap_or(Value::Null);
        (status, value)
    }

    #[tokio::test]
    async fn native_routes_serve() {
        let edge = spawn_edge().await;
        let response = reqwest::Client::new()
            .get(format!("http://{edge}/api/native"))
            .send()
            .await
            .expect("request succeeds");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("x-athena-route-owner")
                .and_then(|value| value.to_str().ok()),
            Some("native")
        );
        let body: Value = response.json().await.expect("native JSON body");
        assert_eq!(body["owner"].as_str(), Some("rust"));
    }

    #[tokio::test]
    async fn unmatched_api_path_is_explicit_404() {
        let edge = spawn_edge().await;
        let (status, body) = get_json(&format!("http://{edge}/api/nonexistent/path")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["failure"]["message"].as_str(), Some("Not Found"));
    }

    #[tokio::test]
    async fn unmatched_grpc_service_never_falls_through_to_the_spa() {
        let static_dir =
            std::env::temp_dir().join(format!("athena-edge-grpc-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&static_dir).expect("create static fixture");
        fs::write(static_dir.join("index.html"), "<html>athena</html>").expect("write index");
        let native = Router::new().route("/api/native", get(|| async { "native" }));
        let app = with_edge_fallback(native, Spa::new(static_dir.clone()));
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/unknown.v1.UnknownService/Call")
                    .header("content-type", "application/grpc")
                    .body(Body::empty())
                    .expect("gRPC request"),
            )
            .await
            .expect("edge response");
        fs::remove_dir_all(static_dir).expect("remove static fixture");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("grpc-status")
                .and_then(|value| value.to_str().ok()),
            Some("12")
        );
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .expect("read gRPC body");
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn unmatched_grpc_web_services_preserve_binary_and_text_trailers() {
        use base64::{engine::general_purpose::STANDARD, Engine as _};

        for content_type in [
            "application/grpc-web+proto",
            "application/grpc-web-text+proto",
        ] {
            let response = with_edge_fallback(
                Router::new().route("/api/native", get(|| async { "native" })),
                Spa::disabled(),
            )
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/unknown.v1.UnknownService/Call")
                    .header("content-type", content_type)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(response.headers()["content-type"], content_type);
            let body = axum::body::to_bytes(response.into_body(), 8192)
                .await
                .unwrap();
            let frame = if content_type.contains("-text") {
                STANDARD.decode(body).unwrap()
            } else {
                body.to_vec()
            };
            assert_eq!(frame[0], 0x80);
            let length = u32::from_be_bytes(frame[1..5].try_into().unwrap()) as usize;
            assert_eq!(frame.len(), 5 + length);
            let trailers = std::str::from_utf8(&frame[5..]).unwrap();
            assert!(trailers.contains("grpc-status: 12\r\n"));
            assert!(trailers.contains("grpc-status-details-bin: "));
        }
    }
}
