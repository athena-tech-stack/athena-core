//! Deliver failed iframe navigations to the existing inspector error bridge.

use axum::{
    body::{to_bytes, Body},
    http::{header, HeaderValue},
    response::Response,
};

/// A failed entry document must report to its parent: the browser can render an
/// HTTP error body as an otherwise successfully loaded iframe. Subresource
/// responses and successful inspector documents keep their original semantics.
pub(super) async fn present_entrypoint_failure(path: &str, response: Response) -> Response {
    if path != "dist/index.html"
        || !(response.status().is_client_error() || response.status().is_server_error())
    {
        return response;
    }

    let (mut parts, body) = response.into_parts();
    let bytes = to_bytes(body, 16 * 1024).await.unwrap_or_default();
    let detail = serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|value| value["failure"]["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| String::from_utf8_lossy(&bytes).trim().to_owned());
    let message = if detail.is_empty() {
        format!(
            "Inspector entry document returned HTTP {}",
            parts.status.as_u16()
        )
    } else {
        format!("HTTP {}: {detail}", parts.status.as_u16())
    };
    let observation = serde_json::json!({
        "type": "inspector_error",
        "kind": "load",
        "recoverable": false,
        "message": message.chars().take(4096).collect::<String>(),
    })
    .to_string()
    .replace('<', "\\u003c")
    .replace('\u{2028}', "\\u2028")
    .replace('\u{2029}', "\\u2029");

    // The parent admits messages only from its exact iframe and minted origin.
    // This document contains no credentials and grants no additional access.
    let document = format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><title>Inspector unavailable</title></head><body><script>window.parent.postMessage({observation}, '*');</script></body></html>"
    );
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    parts
        .headers
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.remove(header::CONTENT_ENCODING);
    Response::from_parts(parts, Body::from(document))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::StatusCode, response::IntoResponse};

    #[tokio::test]
    async fn host_unavailability_reports_to_the_shell_and_preserves_status_and_headers() {
        let mut original = (
            StatusCode::SERVICE_UNAVAILABLE,
            "inspector host unavailable",
        )
            .into_response();
        original.headers_mut().insert(
            header::SET_COOKIE,
            HeaderValue::from_static("scoped=grant; HttpOnly"),
        );
        original
            .headers_mut()
            .insert(header::CONTENT_LENGTH, HeaderValue::from_static("26"));
        let response = present_entrypoint_failure("dist/index.html", original).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "text/html; charset=utf-8"
        );
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(
            response.headers()[header::SET_COOKIE],
            "scoped=grant; HttpOnly"
        );
        assert!(!response.headers().contains_key(header::CONTENT_LENGTH));
        let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
        let document = String::from_utf8(bytes.to_vec()).unwrap();
        let payload = document
            .split("postMessage(")
            .nth(1)
            .unwrap()
            .split(", '*');")
            .next()
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(payload).unwrap(),
            serde_json::json!({
                "type": "inspector_error", "kind": "load", "recoverable": false,
                "message": "HTTP 503: inspector host unavailable",
            })
        );
    }

    #[tokio::test]
    async fn successful_documents_and_failed_subresources_are_unchanged() {
        for (path, status) in [
            ("dist/index.html", StatusCode::OK),
            ("dist/app.js", StatusCode::SERVICE_UNAVAILABLE),
            ("dist/theme.css", StatusCode::NOT_FOUND),
        ] {
            let response =
                present_entrypoint_failure(path, (status, "original bytes").into_response()).await;
            assert_eq!(response.status(), status);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "text/plain; charset=utf-8"
            );
            assert_eq!(
                to_bytes(response.into_body(), 4096).await.unwrap(),
                "original bytes"
            );
        }
    }

    #[tokio::test]
    async fn diagnostics_are_bounded_and_cannot_inject_markup() {
        let failure = serde_json::json!({"failure": {"message": "</script><script>injected()</script>\u{2028}detail"}});
        let response = present_entrypoint_failure(
            "dist/index.html",
            (StatusCode::BAD_GATEWAY, axum::Json(failure)).into_response(),
        )
        .await;
        let document = String::from_utf8(
            to_bytes(response.into_body(), 32 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(document.matches("<script>").count(), 1);
        assert_eq!(document.matches("</script>").count(), 1);
        assert!(document.contains("\\u003c/script>"));
        assert!(document.contains("\\u2028"));

        let response = present_entrypoint_failure(
            "dist/index.html",
            (StatusCode::BAD_GATEWAY, "x".repeat(20 * 1024)).into_response(),
        )
        .await;
        let document = String::from_utf8(
            to_bytes(response.into_body(), 32 * 1024)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(document.contains("Inspector entry document returned HTTP 502"));
        assert!(document.len() < 1024);
    }
}
