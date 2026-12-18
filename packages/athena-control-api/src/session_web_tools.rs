//! Authenticated session web-tool execution through the hosted server provider.

use crate::ApplicationError;

use athena_core_control_service::store::{session_attachments, PgCoreControlStore, StoreError};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use serde_json::{json, Map, Value};
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthConfig};

#[derive(Clone)]
struct WebToolState {
    application: WebToolApplication,
    auth: AuthConfig,
}

#[derive(Clone)]
pub(crate) struct WebToolApplication {
    store: PgCoreControlStore,
    web_search: crate::config::WebSearchConfig,
}

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    web_search: crate::config::WebSearchConfig,
) -> Router {
    Router::new()
        .route(
            "/api/labs/:lab_id/sessions/:session_id/web-tools",
            post(execute_web_tool),
        )
        .with_state(WebToolState {
            auth,
            application: WebToolApplication { store, web_search },
        })
}

fn error(status: StatusCode, detail: impl Into<String>) -> ApplicationError {
    ApplicationError::known_from_status(status, detail)
}

fn store_error(error_value: StoreError) -> ApplicationError {
    ApplicationError::known_from_store_error(error_value)
}

fn bounded_i64(parameters: &Value, field: &str, default: i64, min: i64, max: i64) -> i64 {
    parameters
        .get(field)
        .and_then(Value::as_i64)
        .unwrap_or(default)
        .clamp(min, max)
}

fn normalized_strings(parameters: &Value, field: &str) -> Vec<String> {
    parameters
        .get(field)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .collect()
}

fn exa_contents(
    mode: &str,
    max_characters: i64,
    max_age_hours: Option<i64>,
    query: Option<&str>,
) -> Value {
    let mut contents = Map::new();
    match mode {
        "highlights" => {
            let mut config = json!({"maxCharacters": max_characters});
            if let Some(query) = query {
                config["query"] = json!(query);
            }
            contents.insert("highlights".to_string(), config);
        }
        "summary" => {
            contents.insert(
                "summary".to_string(),
                query.map_or(Value::Bool(true), |query| json!({"query": query})),
            );
        }
        "none" => {}
        _ => {
            contents.insert(
                "text".to_string(),
                json!({"maxCharacters": max_characters, "verbosity": "compact"}),
            );
        }
    }
    if let Some(max_age_hours) = max_age_hours {
        contents.insert("maxAgeHours".to_string(), json!(max_age_hours));
    }
    Value::Object(contents)
}

async fn exa_post(
    config: &crate::config::WebSearchConfig,
    path: &str,
    payload: Value,
) -> Result<Value, String> {
    let Some(api_key) = config.exa_api_key.as_deref() else {
        return Err("EXA_API_KEY is missing".to_string());
    };
    let response = reqwest::Client::builder()
        .timeout(config.timeout)
        .build()
        .map_err(|build_error| build_error.to_string())?
        .post(format!(
            "{}/{}",
            config.exa_api_base_url,
            path.trim_start_matches('/')
        ))
        .header("x-api-key", api_key)
        .json(&payload)
        .send()
        .await
        .map_err(|request_error| request_error.to_string())?;
    let status = response.status();
    let body: Value = response
        .json()
        .await
        .map_err(|_| "Exa returned a non-JSON response".to_string())?;
    if !status.is_success() {
        let detail = body
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("Exa request failed");
        return Err(format!("Exa request failed with HTTP {status}: {detail}"));
    }
    if !body.is_object() {
        return Err("Exa returned an invalid response shape".to_string());
    }
    Ok(body)
}

fn normalize_exa_results(data: &Value) -> Vec<Value> {
    data.get("results")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .map(|item| {
            json!({
                "title": item.get("title"),
                "url": item.get("url"),
                "published_date": item.get("publishedDate"),
                "author": item.get("author"),
                "image": item.get("image"),
                "favicon": item.get("favicon"),
                "text": item.get("text"),
                "highlights": item.get("highlights").filter(|value| value.is_array()).cloned().unwrap_or_else(|| json!([])),
                "highlight_scores": item.get("highlightScores").filter(|value| value.is_array()).cloned().unwrap_or_else(|| json!([])),
                "summary": item.get("summary"),
            })
        })
        .collect()
}

fn exa_cost_dollars(data: &Value) -> Value {
    data.get("costDollars")
        .and_then(|value| value.get("total"))
        .filter(|value| value.is_number())
        .cloned()
        .unwrap_or(Value::Null)
}

async fn server_web_call(
    config: &crate::config::WebSearchConfig,
    tool_name: &str,
    parameters: &Value,
) -> Result<Value, String> {
    if config.provider != crate::config::WebSearchProvider::Exa {
        return Err("ATHENA_WEB_SEARCH_PROVIDER=exa is not configured".to_string());
    }
    match tool_name {
        "search" => {
            let query = parameters
                .get("query")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "query is required".to_string())?;
            let search_type = parameters
                .get("search_type")
                .and_then(Value::as_str)
                .unwrap_or("auto");
            if !matches!(
                search_type,
                "auto" | "fast" | "instant" | "deep-lite" | "deep" | "deep-reasoning"
            ) {
                return Err(
                    "search_type must be one of: auto, fast, instant, deep-lite, deep, deep-reasoning"
                        .to_string(),
                );
            }
            let num_results = bounded_i64(parameters, "num_results", 5, 1, 10);
            let mode = parameters
                .get("content_mode")
                .and_then(Value::as_str)
                .unwrap_or("highlights");
            if !matches!(mode, "none" | "highlights" | "text" | "summary") {
                return Err(
                    "content_mode must be one of: none, highlights, text, summary".to_string(),
                );
            }
            let max_characters = bounded_i64(parameters, "max_characters", 4_000, 500, 20_000);
            let max_age = parameters.get("max_age_hours").and_then(Value::as_i64);
            let mut request = json!({
                "query": query,
                "type": search_type,
                "numResults": num_results,
            });
            let contents = exa_contents(mode, max_characters, max_age, Some(query));
            if contents.as_object().is_some_and(|value| !value.is_empty()) {
                request["contents"] = contents;
            }
            let include = normalized_strings(parameters, "include_domains");
            let exclude = normalized_strings(parameters, "exclude_domains");
            if !include.is_empty() {
                request["includeDomains"] = json!(include);
            }
            if !exclude.is_empty() {
                request["excludeDomains"] = json!(exclude);
            }
            let data = exa_post(config, "search", request).await?;
            let results = normalize_exa_results(&data);
            Ok(json!({
                "route_used": "server",
                "provider": "exa",
                "query": query,
                "search_type": data.get("searchType"),
                "request_id": data.get("requestId"),
                "result_count": results.len(),
                "results": results,
                "cost_dollars": exa_cost_dollars(&data),
                "output": data.get("output").filter(|value| value.is_object()),
            }))
        }
        "fetch" => {
            let url = parameters
                .get("url")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "url is required".to_string())?;
            let mode = parameters
                .get("content_mode")
                .and_then(Value::as_str)
                .unwrap_or("text");
            if !matches!(mode, "none" | "highlights" | "text" | "summary") {
                return Err(
                    "content_mode must be one of: none, highlights, text, summary".to_string(),
                );
            }
            let max_characters = bounded_i64(parameters, "max_characters", 20_000, 500, 50_000);
            let max_age = parameters.get("max_age_hours").and_then(Value::as_i64);
            let query = parameters.get("query").and_then(Value::as_str);
            let mut request = json!({"urls": [url]});
            if let Value::Object(contents) = exa_contents(mode, max_characters, max_age, query) {
                request
                    .as_object_mut()
                    .expect("request object")
                    .extend(contents);
            }
            let data = exa_post(config, "contents", request).await?;
            let results = normalize_exa_results(&data);
            Ok(json!({
                "route_used": "server",
                "provider": "exa",
                "url": url,
                "request_id": data.get("requestId"),
                "result_count": results.len(),
                "results": results,
                "statuses": data.get("statuses").filter(|value| value.is_array()).cloned().unwrap_or_else(|| json!([])),
                "cost_dollars": exa_cost_dollars(&data),
            }))
        }
        _ => Err("unsupported web tool".to_string()),
    }
}

async fn execute_web_tool(
    State(state): State<WebToolState>,
    headers: HeaderMap,
    crate::ApiPath((lab_id, session_id)): crate::ApiPath<(Uuid, Uuid)>,
    crate::ApiJson(body): crate::ApiJson<Value>,
) -> Result<Json<Value>, ApplicationError> {
    let user =
        authenticate_human_user(state.application.store.pool(), &state.auth, &headers).await?;
    execute_web_tool_for_user(&state.application, lab_id, session_id, user.user_id, body)
        .await
        .map(Json)
}

pub(crate) fn web_tool_application(
    store: PgCoreControlStore,
    web_search: crate::config::WebSearchConfig,
) -> WebToolApplication {
    WebToolApplication { store, web_search }
}

pub(crate) async fn execute_web_tool_for_user(
    state: &WebToolApplication,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
    body: Value,
) -> Result<Value, ApplicationError> {
    if session_attachments::visible_session(state.store.pool(), lab_id, session_id, user_id, false)
        .await
        .map_err(store_error)?
        .is_none()
    {
        return Err(error(StatusCode::NOT_FOUND, "Session not found"));
    }
    let tool_name = body.get("tool_name").and_then(Value::as_str).unwrap_or("");
    if !matches!(tool_name, "search" | "fetch") {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported web tool",
        ));
    }
    let route = body
        .get("route")
        .and_then(Value::as_str)
        .unwrap_or("server");
    if route != "server" {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "web tools execute on the hosted server",
        ));
    }
    let parameters = body.get("parameters").cloned().unwrap_or_else(|| json!({}));
    if !parameters.is_object() {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "parameters must be an object",
        ));
    }
    match server_web_call(&state.web_search, tool_name, &parameters).await {
        Ok(payload) => Ok(payload),
        Err(server_failure) => Err(error(
            StatusCode::BAD_GATEWAY,
            format!("Server-side web tool is unavailable; {server_failure}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::exa_cost_dollars;
    use athena_core_control::validate_session_tool_output;
    use serde_json::json;

    #[test]
    fn exa_cost_breakdown_is_projected_to_canonical_total() {
        let response = json!({
            "costDollars": {
                "total": 0.007,
                "search": {"neural": 0.007}
            }
        });

        assert_eq!(exa_cost_dollars(&response), json!(0.007));

        let output = json!({
            "route_used": "server",
            "provider": "exa",
            "query": "seismic processing",
            "search_type": "auto",
            "request_id": "req-1",
            "result_count": 0,
            "results": [],
            "cost_dollars": exa_cost_dollars(&response),
            "output": null
        });
        validate_session_tool_output("athena_web", &output)
            .expect("projected web output must satisfy the canonical contract");
    }
}
