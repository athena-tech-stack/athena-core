//! Request-id middleware, ported from `middleware/request_logging.py`.
//!
//! Passthrough-or-generate `X-Request-ID` (uuid4 format, matching
//! `core/logging.py::generate_request_id`), stamp it on the response, and
//! emit one structured completion line per request at a status-derived level
//! (5xx error except 503, 4xx warn, otherwise info).

use axum::{
    body::Body,
    http::{HeaderValue, Request, Response, StatusCode},
    middleware::Next,
    response::IntoResponse,
};
use futures_util::FutureExt;
use std::panic::AssertUnwindSafe;
use std::time::Instant;
use uuid::Uuid;

use crate::auth::AuthConfig;

const REQUEST_ID_HEADER: &str = "x-request-id";

#[derive(Clone)]
pub struct RequestLoggingConfig {
    auth: AuthConfig,
    gcp_project_id: Option<String>,
}

impl RequestLoggingConfig {
    pub fn new(auth: AuthConfig, gcp_project_id: Option<String>) -> Self {
        Self {
            auth,
            gcp_project_id,
        }
    }
}

pub async fn request_id_middleware(
    axum::extract::State(config): axum::extract::State<RequestLoggingConfig>,
    req: Request<Body>,
    next: Next,
) -> Response<Body> {
    let request_id = req
        .headers()
        .get(REQUEST_ID_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let user_id = crate::auth::optional_user_id(&config.auth, req.headers())
        .map(|user_id| user_id.to_string());
    let cloud_trace = config.gcp_project_id.as_ref().and_then(|project_id| {
        req.headers()
            .get("x-cloud-trace-context")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split('/').next())
            .map(str::trim)
            .filter(|trace_id| !trace_id.is_empty())
            .map(|trace_id| format!("projects/{project_id}/traces/{trace_id}"))
    });
    let start = Instant::now();

    let mut response = match AssertUnwindSafe(next.run(req)).catch_unwind().await {
        Ok(response) => response,
        Err(panic) => {
            let error = panic
                .downcast_ref::<&str>()
                .map(|value| (*value).to_string())
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "request handler panicked".to_string());
            let duration_ms = start.elapsed().as_secs_f64() * 1000.0;
            tracing::warn!(
                request_id = request_id.as_str(),
                method = method.as_str(),
                path = path.as_str(),
                user_id = user_id.as_deref().unwrap_or(""),
                cloud_trace = cloud_trace.as_deref().unwrap_or(""),
                status = 500u16,
                duration_ms,
                error = error.as_str(),
                "request_error"
            );
            (StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error").into_response()
        }
    };

    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert(REQUEST_ID_HEADER, value);
    }

    let status = response.status().as_u16();
    let duration_ms = start.elapsed().as_secs_f64() * 1000.0;
    if status >= 500 && status != 503 {
        tracing::error!(
            request_id = request_id.as_str(),
            method = method.as_str(),
            path = path.as_str(),
            user_id = user_id.as_deref().unwrap_or(""),
            cloud_trace = cloud_trace.as_deref().unwrap_or(""),
            status,
            duration_ms,
            "request_completed"
        );
    } else if status >= 400 {
        tracing::warn!(
            request_id = request_id.as_str(),
            method = method.as_str(),
            path = path.as_str(),
            user_id = user_id.as_deref().unwrap_or(""),
            cloud_trace = cloud_trace.as_deref().unwrap_or(""),
            status,
            duration_ms,
            "request_completed"
        );
    } else {
        tracing::info!(
            request_id = request_id.as_str(),
            method = method.as_str(),
            path = path.as_str(),
            user_id = user_id.as_deref().unwrap_or(""),
            cloud_trace = cloud_trace.as_deref().unwrap_or(""),
            status,
            duration_ms,
            "request_completed"
        );
    }
    response
}
