//! Canonical JSON request extractors for the Rust HTTP control edge.
//!
//! All HTTP JSON deserialization failures project through `ApplicationError`
//! so clients always receive Athena's structured `{ "failure": ... }` envelope
//! rather than Axum's plain-text `JsonRejection`.

use axum::{
    body::Bytes,
    extract::{FromRequest, FromRequestParts, Path, Query, Request},
    http::{header, request::Parts, HeaderMap, StatusCode},
    Form, Json,
};
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::application_error::ApplicationError;

/// Required JSON request body extractor that projects rejections into `ApplicationError`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiJson<T>(pub T);

impl<T: schemars::JsonSchema> aide::OperationInput for ApiJson<T> {
    fn operation_input(ctx: &mut aide::gen::GenContext, operation: &mut aide::openapi::Operation) {
        <Json<T> as aide::OperationInput>::operation_input(ctx, operation);
    }

    fn inferred_early_responses(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Vec<(Option<u16>, aide::openapi::Response)> {
        <Json<T> as aide::OperationInput>::inferred_early_responses(ctx, operation)
    }
}

#[axum::async_trait]
impl<T, S> FromRequest<S> for ApiJson<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApplicationError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Json::<T>::from_request(req, state).await {
            Ok(Json(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApplicationError::known_from_status(
                rejection.status(),
                rejection.body_text(),
            )),
        }
    }
}

/// Optional JSON object request body extractor.
///
/// Empty or whitespace-only bodies resolve to `T::default()` regardless of
/// `Content-Type`. Non-empty bodies must be JSON objects deserializing into `T`;
/// malformed JSON or wrong content types fail closed with `ApplicationError`
/// rather than being silently coerced to `None`.
#[derive(Debug, Clone, Copy, Default)]
pub struct OptionalApiJson<T>(pub T);

impl<T: schemars::JsonSchema> aide::OperationInput for OptionalApiJson<T> {
    fn operation_input(ctx: &mut aide::gen::GenContext, operation: &mut aide::openapi::Operation) {
        <Option<Json<T>> as aide::OperationInput>::operation_input(ctx, operation);
    }

    fn inferred_early_responses(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Vec<(Option<u16>, aide::openapi::Response)> {
        <Option<Json<T>> as aide::OperationInput>::inferred_early_responses(ctx, operation)
    }
}

#[axum::async_trait]
impl<T, S> FromRequest<S> for OptionalApiJson<T>
where
    T: DeserializeOwned + Default,
    S: Send + Sync,
{
    type Rejection = ApplicationError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let has_json_content_type = has_json_content_type(req.headers());
        let bytes = Bytes::from_request(req, state).await.map_err(|rejection| {
            ApplicationError::known_from_status(rejection.status(), rejection.body_text())
        })?;
        if bytes.iter().all(u8::is_ascii_whitespace) {
            return Ok(Self(T::default()));
        }
        if !has_json_content_type {
            return Err(ApplicationError::known_from_status(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Expected request with `Content-Type: application/json`",
            ));
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|error| {
            ApplicationError::known_from_status(
                StatusCode::BAD_REQUEST,
                format!("Failed to parse the request body as JSON: {error}"),
            )
        })?;
        if !value.is_object() {
            return Err(ApplicationError::known_from_status(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Expected JSON object request body",
            ));
        }
        serde_json::from_value(value).map(Self).map_err(|error| {
            ApplicationError::known_from_status(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!("Failed to deserialize the JSON body into the target type: {error}"),
            )
        })
    }
}

/// Path parameter extractor that projects rejections into `ApplicationError`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiPath<T>(pub T);

impl<T: schemars::JsonSchema> aide::OperationInput for ApiPath<T> {
    fn operation_input(ctx: &mut aide::gen::GenContext, operation: &mut aide::openapi::Operation) {
        <Path<T> as aide::OperationInput>::operation_input(ctx, operation);
    }

    fn inferred_early_responses(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Vec<(Option<u16>, aide::openapi::Response)> {
        <Path<T> as aide::OperationInput>::inferred_early_responses(ctx, operation)
    }
}

#[axum::async_trait]
impl<T, S> FromRequestParts<S> for ApiPath<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = ApplicationError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Path::<T>::from_request_parts(parts, state).await {
            Ok(Path(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApplicationError::known_from_status(
                rejection.status(),
                rejection.body_text(),
            )),
        }
    }
}

/// Query parameter extractor that projects rejections into `ApplicationError`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiQuery<T>(pub T);

impl<T: schemars::JsonSchema> aide::OperationInput for ApiQuery<T> {
    fn operation_input(ctx: &mut aide::gen::GenContext, operation: &mut aide::openapi::Operation) {
        <Query<T> as aide::OperationInput>::operation_input(ctx, operation);
    }

    fn inferred_early_responses(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Vec<(Option<u16>, aide::openapi::Response)> {
        <Query<T> as aide::OperationInput>::inferred_early_responses(ctx, operation)
    }
}

#[axum::async_trait]
impl<T, S> FromRequestParts<S> for ApiQuery<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApplicationError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match Query::<T>::from_request_parts(parts, state).await {
            Ok(Query(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApplicationError::known_from_status(
                rejection.status(),
                rejection.body_text(),
            )),
        }
    }
}

/// URL-encoded form body extractor that projects rejections into `ApplicationError`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ApiForm<T>(pub T);

impl<T: schemars::JsonSchema> aide::OperationInput for ApiForm<T> {
    fn operation_input(ctx: &mut aide::gen::GenContext, operation: &mut aide::openapi::Operation) {
        <Form<T> as aide::OperationInput>::operation_input(ctx, operation);
    }

    fn inferred_early_responses(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Vec<(Option<u16>, aide::openapi::Response)> {
        <Form<T> as aide::OperationInput>::inferred_early_responses(ctx, operation)
    }
}

#[axum::async_trait]
impl<T, S> FromRequest<S> for ApiForm<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = ApplicationError;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        match Form::<T>::from_request(req, state).await {
            Ok(Form(value)) => Ok(Self(value)),
            Err(rejection) => Err(ApplicationError::known_from_status(
                rejection.status(),
                rejection.body_text(),
            )),
        }
    }
}

fn has_json_content_type(headers: &HeaderMap) -> bool {
    let Some(content_type) = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let media_type = content_type
        .split(';')
        .next()
        .map(str::trim)
        .unwrap_or_default();
    let Some((ty, subtype)) = media_type.split_once('/') else {
        return false;
    };
    ty.eq_ignore_ascii_case("application")
        && (subtype.eq_ignore_ascii_case("json") || subtype.to_ascii_lowercase().ends_with("+json"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, routing::post, Router};
    use serde::Deserialize;
    use tower::ServiceExt;

    #[derive(Debug, Default, Deserialize, PartialEq, Eq)]
    struct RequiredBody {
        name: String,
    }

    #[derive(Debug, Default, Deserialize, PartialEq, Eq)]
    struct OptionalBody {
        #[serde(default)]
        return_url: Option<String>,
    }

    async fn required_handler(ApiJson(body): ApiJson<RequiredBody>) -> Json<Value> {
        Json(serde_json::json!({ "name": body.name }))
    }

    async fn optional_handler(OptionalApiJson(body): OptionalApiJson<OptionalBody>) -> Json<Value> {
        Json(serde_json::json!({ "return_url": body.return_url }))
    }

    async fn response_json(response: axum::response::Response) -> (StatusCode, Value) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1_000_000)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes).expect("error response must be valid JSON");
        (status, body)
    }

    #[tokio::test]
    async fn api_json_returns_structured_failure_on_rejections() {
        let app = Router::new().route("/required", post(required_handler));

        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::post("/required")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["failure"]["kind"], "invalid_argument");
        assert_eq!(body["failure"]["code"], "invalid_argument");

        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::post("/required")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{}"))
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["failure"]["kind"], "invalid_argument");

        let (status, body) = response_json(
            app.oneshot(
                Request::post("/required")
                    .header(header::CONTENT_TYPE, "text/plain")
                    .body(Body::from(r#"{"name":"ok"}"#))
                    .unwrap(),
            )
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(body["failure"]["kind"], "invalid_argument");
    }

    #[tokio::test]
    async fn optional_api_json_accepts_empty_and_object_and_rejects_malformed() {
        let app = Router::new().route("/optional", post(optional_handler));

        // Empty body without Content-Type succeeds with Default.
        let (status, body) = response_json(
            app.clone()
                .oneshot(Request::post("/optional").body(Body::empty()).unwrap())
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["return_url"].is_null());

        // Empty body with Content-Type: application/json also succeeds with Default.
        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::post("/optional")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("   "))
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(body["return_url"].is_null());

        // Valid JSON object deserializes into T.
        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::post("/optional")
                        .header(header::CONTENT_TYPE, "application/json; charset=utf-8")
                        .body(Body::from(r#"{"return_url":"https://app.example.test"}"#))
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["return_url"], "https://app.example.test");

        // Malformed JSON fails closed with structured 400.
        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::post("/optional")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("{"))
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["failure"]["kind"], "invalid_argument");

        // Non-object JSON fails closed with structured 422.
        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::post("/optional")
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from("[]"))
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["failure"]["kind"], "invalid_argument");

        // Non-empty body without application/json fails closed with structured 415.
        let (status, body) = response_json(
            app.oneshot(
                Request::post("/optional")
                    .header(header::CONTENT_TYPE, "text/plain")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(body["failure"]["kind"], "invalid_argument");
    }

    #[derive(Debug, Deserialize)]
    struct QueryBody {
        limit: u32,
    }

    #[derive(Debug, Deserialize)]
    struct FormBody {
        username: String,
    }

    async fn path_handler(ApiPath(id): ApiPath<uuid::Uuid>) -> Json<Value> {
        Json(serde_json::json!({ "id": id }))
    }

    async fn query_handler(ApiQuery(query): ApiQuery<QueryBody>) -> Json<Value> {
        Json(serde_json::json!({ "limit": query.limit }))
    }

    async fn form_handler(ApiForm(form): ApiForm<FormBody>) -> Json<Value> {
        Json(serde_json::json!({ "username": form.username }))
    }

    #[tokio::test]
    async fn api_path_query_and_form_return_structured_failures() {
        let app = Router::new()
            .route("/items/:id", axum::routing::get(path_handler))
            .route("/search", axum::routing::get(query_handler))
            .route("/login", post(form_handler));

        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::get("/items/not-a-uuid")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["failure"]["kind"], "invalid_argument");

        let (status, body) = response_json(
            app.clone()
                .oneshot(
                    Request::get("/search?limit=abc")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body["failure"]["kind"], "invalid_argument");

        let (status, body) = response_json(
            app.oneshot(
                Request::post("/login")
                    .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
                    .body(Body::from("wrong=1"))
                    .unwrap(),
            )
            .await
            .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["failure"]["kind"], "invalid_argument");
    }

    #[test]
    fn http_handlers_use_canonical_api_json_extractors() {
        let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let roots = [
            manifest_dir.join("src"),
            manifest_dir.join("../athena-control-api-hosted/src"),
        ];
        let mut violations = Vec::new();
        for root in roots {
            if !root.exists() {
                continue;
            }
            scan_dir_for_bare_json(&root, &mut violations);
        }
        assert!(
            violations.is_empty(),
            "HTTP handlers must use `ApiJson<T>` or `OptionalApiJson<T>` instead of bare `axum::Json<T>`:\n{}",
            violations.join("\n"),
        );
    }

    fn scan_dir_for_bare_json(dir: &std::path::Path, violations: &mut Vec<String>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                if path.file_name().is_some_and(|name| name == "tests") {
                    continue;
                }
                scan_dir_for_bare_json(&path, violations);
                continue;
            }
            if path.extension().and_then(|ext| ext.to_str()) != Some("rs") {
                continue;
            }
            let path_str = path.to_string_lossy();
            if path_str.ends_with("http/json.rs")
                || path_str.ends_with("tests.rs")
                || path_str.contains("_tests.rs")
            {
                continue;
            }
            let content = std::fs::read_to_string(&path).unwrap();
            let mut in_inline_test_mod = false;
            let mut prev_cfg_test = false;
            for (idx, line) in content.lines().enumerate() {
                let trimmed = line.trim();
                if trimmed == "#[cfg(test)]" {
                    prev_cfg_test = true;
                    continue;
                }
                if prev_cfg_test && trimmed.starts_with("mod ") && trimmed.ends_with('{') {
                    in_inline_test_mod = true;
                }
                prev_cfg_test = false;
                if in_inline_test_mod {
                    continue;
                }
                if has_bare_json_extractor(trimmed) {
                    violations.push(format!("{}:{}: {}", path_str, idx + 1, trimmed));
                }
            }
        }
    }

    fn has_bare_json_extractor(line: &str) -> bool {
        if line.contains("Option<Json<")
            || line.contains("Option<axum::Json<")
            || line.contains("UseApi(Json(")
            || line.contains("UseApi(Path(")
            || line.contains("UseApi(Query(")
            || line.contains("UseApi(Form(")
        {
            return true;
        }
        for name in ["Json", "Path", "Query", "Form"] {
            let needle = format!("{name}(");
            let mut rest = line;
            while let Some(pos) = rest.find(&needle) {
                let prefix = &rest[..pos];
                let is_canonical = prefix.ends_with("Api")
                    || prefix
                        .chars()
                        .last()
                        .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_');
                let after = &rest[pos + needle.len()..];
                if !is_canonical {
                    let mut depth = 1usize;
                    let mut close_idx = None;
                    for (i, ch) in after.char_indices() {
                        match ch {
                            '(' => depth += 1,
                            ')' => {
                                depth -= 1;
                                if depth == 0 {
                                    close_idx = Some(i);
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    if let Some(close) = close_idx {
                        let after_close = after[close + 1..].trim_start();
                        if after_close.starts_with(':') {
                            let ty = after_close[1..].trim_start();
                            if ty.starts_with(&format!("{name}<"))
                                || ty.starts_with(&format!("axum::{name}<"))
                                || ty.starts_with(&format!("axum::extract::{name}<"))
                            {
                                return true;
                            }
                        }
                    }
                }
                rest = after;
            }
        }
        false
    }
}
