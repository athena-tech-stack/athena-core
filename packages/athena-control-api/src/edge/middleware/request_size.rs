//! Request size limiting, ported from `middleware/request_size.py`.
//!
//! Declared Content-Length above 10 MiB → 413 `text/plain` "Request body too
//! large". Chunked transfer-encoding is allowed only for Upgrade requests and
//! MCP requests; otherwise a chunked request without a
//! Content-Length is rejected 411 "Content-Length header required". Bodies
//! without either header pass through, exactly like the Python middleware.

use axum::{
    body::Body,
    http::{
        header::{CONTENT_LENGTH, TRANSFER_ENCODING, UPGRADE},
        Request, Response, StatusCode,
    },
    middleware::Next,
    response::IntoResponse,
};

pub const MAX_REQUEST_BODY_SIZE: u64 = 10 * 1024 * 1024;

pub async fn request_size_middleware(req: Request<Body>, next: Next) -> Response<Body> {
    let content_length = req
        .headers()
        .get(CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if content_length.is_some_and(|length| length > MAX_REQUEST_BODY_SIZE) {
        return plain_text(StatusCode::PAYLOAD_TOO_LARGE, "Request body too large");
    }

    let is_chunked = req
        .headers()
        .get(TRANSFER_ENCODING)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.to_lowercase().contains("chunked"));
    if is_chunked {
        let is_upgrade = req.headers().contains_key(UPGRADE);
        // MCP enforces its own streaming body limit in the protocol SDK.
        let is_mcp = req.uri().path() == "/mcp";
        if !is_upgrade && !is_mcp && content_length.is_none() {
            return plain_text(
                StatusCode::LENGTH_REQUIRED,
                "Content-Length header required",
            );
        }
    }

    next.run(req).await
}

fn plain_text(status: StatusCode, body: &'static str) -> Response<Body> {
    (
        status,
        [("content-type", "text/plain; charset=utf-8")],
        body,
    )
        .into_response()
}
