//! Canonical OpenAPI 3.1 specification and single public HTTP API router.
//!
//! Both `http::native_edge_routes` (runtime serving) and `build_openapi_spec`
//! (OpenAPI export) assemble routes through `public_api_router` so production
//! endpoints and generated specs cannot drift.

use std::sync::Arc;
use std::time::Duration;

use aide::openapi::{Components, Contact, Info, OpenApi, SecurityScheme, Server};
use athena_core_control_service::store::PgCoreControlStore;
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::Value;
use tokio_util::sync::CancellationToken;

use crate::auth::AuthConfig;

/// Default public server URL used when exporting the committed OpenAPI spec
/// or when no explicit deployment `public_server_url` is configured.
pub const DEFAULT_OPENAPI_SERVER_URL: &str = "https://buildathena.dev";

/// JSON response wrapper with `aide::OperationOutput` support for canonical
/// protobuf-JSON and pre-serialized response types.
pub(crate) struct OpenApiJson<T>(pub T);

impl<T: Serialize> IntoResponse for OpenApiJson<T> {
    fn into_response(self) -> Response {
        axum::Json(self.0).into_response()
    }
}

impl<T: schemars::JsonSchema> aide::OperationOutput for OpenApiJson<T> {
    type Inner = T;

    fn operation_response(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Option<aide::openapi::Response> {
        axum::Json::<T>::operation_response(ctx, operation)
    }

    fn inferred_responses(
        ctx: &mut aide::gen::GenContext,
        operation: &mut aide::openapi::Operation,
    ) -> Vec<(Option<u16>, aide::openapi::Response)> {
        axum::Json::<T>::inferred_responses(ctx, operation)
    }
}

/// Dependencies shared by all canonical public HTTP API route modules.
pub(crate) struct PublicApiDeps {
    pub(crate) store: PgCoreControlStore,
    pub(crate) runtime_state: RuntimePlaneState,
    pub(crate) auth: AuthConfig,
    pub(crate) edition: crate::edition::EditionExtension,
    pub(crate) managed_upload_url_expiry: Duration,
    pub(crate) inference: Arc<crate::config::InferenceConfig>,
    pub(crate) credential_cipher:
        Option<Arc<athena_core_control_service::crypto::CredentialCipher>>,
    pub(crate) reference_urls: athena_core_control::references::ReferenceUrls,
    pub(crate) launch_services: crate::run_api::launch::RunLaunchServices,
    pub(crate) worker_gateway: crate::runtime::RuntimeWorkerGateway,
    pub(crate) response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    pub(crate) session_application: crate::session_api::SessionApplication,
}

/// Canonical public HTTP API router.
///
/// Mounted directly by `http::native_edge_routes` and inspected by
/// `build_openapi_spec` so runtime routing and OpenAPI stay in lockstep.
pub(crate) fn public_api_router(deps: PublicApiDeps) -> aide::axum::ApiRouter {
    aide::axum::ApiRouter::new()
        .merge(crate::rbac_routes::public_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
        ))
        .merge(crate::labs_read::public_api_routes(
            deps.store.clone(),
            deps.runtime_state.clone(),
            deps.auth.clone(),
        ))
        .merge(crate::labs_write::public_mutation_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
            deps.managed_upload_url_expiry,
        ))
        .merge(crate::labs_write::public_create_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
            deps.edition.clone(),
        ))
        .merge(crate::labs_write::public_team_scoped_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
            deps.edition,
        ))
        .merge(crate::runs_browser::create::public_create_api_routes(
            deps.auth.clone(),
            deps.launch_services,
        ))
        .merge(crate::runs_browser::public_list_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
        ))
        .merge(crate::runs_browser::public_read_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
        ))
        .merge(crate::runs_browser::public_inspect_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
        ))
        .merge(crate::runs_browser::public_lifecycle_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
        ))
        .merge(crate::runs_browser::public_command_tail_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state.clone(),
        ))
        .merge(crate::sessions_read::public_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.worker_gateway,
            deps.runtime_state.clone(),
            deps.response_waiters,
            deps.session_application,
        ))
        .merge(crate::workspaces_read::public_api_routes(
            deps.store.clone(),
            deps.runtime_state.clone(),
            deps.auth.clone(),
        ))
        .merge(crate::artifacts_read::public_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.credential_cipher.clone(),
        ))
        .merge(crate::compute::public_summary_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
        ))
        .merge(crate::notes::public_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.runtime_state,
            deps.reference_urls,
        ))
        .merge(crate::models_catalog::public_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.inference.clone(),
            deps.credential_cipher.clone(),
        ))
        .merge(crate::gates::public_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
            deps.credential_cipher.clone(),
            deps.inference,
        ))
        .merge(crate::events::public_api_routes(
            deps.store.clone(),
            deps.auth.clone(),
        ))
        .merge(crate::credentials::public_api_routes(
            deps.store,
            deps.auth,
            deps.credential_cipher,
        ))
}

fn lazy_public_api_deps() -> PublicApiDeps {
    let pool = sqlx::PgPool::connect_lazy("postgres://localhost/athena")
        .expect("lazy postgres pool for OpenAPI assembly");
    let store = PgCoreControlStore::new(pool);
    let auth = AuthConfig::default();
    let runtime_state = RuntimePlaneState::with_shutdown(CancellationToken::new());
    let edition = crate::edition::core_edition();
    let inference = Arc::new(crate::config::InferenceConfig::default());
    let worker_gateway = crate::runtime::RuntimeWorkerGateway::new(None, Duration::from_secs(30));
    let response_waiters = Arc::new(std::sync::Mutex::new(std::collections::HashMap::new()));
    let session_application = crate::session_api::SessionApplication::new(
        store.clone(),
        runtime_state.clone(),
        worker_gateway.clone(),
        None,
        inference.clone(),
        response_waiters.clone(),
        auth.secret_key.clone(),
        600u32,
    );
    let launch_services = crate::run_api::launch::RunLaunchServices {
        store: store.clone(),
        runtime: runtime_state.clone(),
        edition: edition.clone(),
        credential_cipher: None,
        inference: inference.clone(),
        response_waiters: response_waiters.clone(),
        attachment_claim_lease_ttl_seconds: 600i32,
        expansion_safety: crate::config::ExpansionSafetyLimits::default(),
    };
    PublicApiDeps {
        store,
        runtime_state,
        auth,
        edition,
        managed_upload_url_expiry: Duration::from_secs(900),
        inference,
        credential_cipher: None,
        reference_urls: athena_core_control::references::ReferenceUrls::new(
            "https://buildathena.dev",
        )
        .expect("valid reference URL"),
        launch_services,
        worker_gateway,
        response_waiters,
        session_application,
    }
}

/// Build the canonical OpenAPI document for Athena's public HTTP API.
///
/// Uses a lazy PostgreSQL pool so specification generation never requires a
/// live database connection.
pub fn build_openapi_spec() -> OpenApi {
    build_openapi_spec_for_server("https://buildathena.dev")
}

/// Build the canonical OpenAPI document advertising an explicit server URL.
pub fn build_openapi_spec_for_server(server_url: &str) -> OpenApi {
    let _owned_runtime = if tokio::runtime::Handle::try_current().is_err() {
        Some(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime for OpenAPI assembly"),
        )
    } else {
        None
    };
    let _guard = _owned_runtime.as_ref().map(|rt| rt.enter());
    let router = public_api_router(lazy_public_api_deps());
    let normalized_server_url = server_url.trim().trim_end_matches('/');
    let server_url = if normalized_server_url.is_empty() {
        "https://buildathena.dev"
    } else {
        normalized_server_url
    };

    let mut api = OpenApi {
        info: Info {
            title: "Athena HTTP API".to_owned(),
            version: crate::PACKAGE_VERSION.to_owned(),
            description: Some(
                "Programmatic HTTP/JSON API for Athena. Authenticate with a Team API key \
                 (`ath_team_...`) or Lab API key (`ath_lab_...`) using the `Authorization: Bearer <key>` header."
                    .to_owned(),
            ),
            contact: Some(Contact {
                name: Some("Athena".to_owned()),
                url: Some("https://buildathena.dev".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        servers: vec![Server {
            url: server_url.to_owned(),
            description: Some("Athena Server".to_owned()),
            ..Default::default()
        }],
        components: Some(Components {
            security_schemes: [(
                "bearerAuth".to_owned(),
                aide::openapi::ReferenceOr::Item(SecurityScheme::Http {
                    scheme: "bearer".to_owned(),
                    bearer_format: Some("ath_team_... | ath_lab_...".to_owned()),
                    description: Some(
                        "Athena Team API key (`ath_team_...`), Lab API key (`ath_lab_...`), or bearer JWT."
                            .to_owned(),
                    ),
                    extensions: Default::default(),
                }),
            )]
            .into_iter()
            .collect(),
            ..Default::default()
        }),
        ..Default::default()
    };

    let _finished = router.finish_api(&mut api);
    api
}

/// Render the canonical OpenAPI document as deterministic, pretty-printed JSON.
pub fn render_openapi_json() -> Result<String, serde_json::Error> {
    render_openapi_json_for_server(DEFAULT_OPENAPI_SERVER_URL)
}

/// Render the canonical OpenAPI document for a specific deployment server URL.
pub fn render_openapi_json_for_server(server_url: &str) -> Result<String, serde_json::Error> {
    let spec = build_openapi_spec_for_server(server_url);
    let value = serde_json::to_value(&spec)?;
    let sorted = sort_json_keys(value);
    let mut rendered = serde_json::to_string_pretty(&sorted)?;
    rendered.push('\n');
    Ok(rendered)
}

fn sort_json_keys(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(String, Value)> = map.into_iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.cmp(b));
            let mut sorted = serde_json::Map::with_capacity(entries.len());
            for (key, val) in entries {
                sorted.insert(key, sort_json_keys(val));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(sort_json_keys).collect()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn run_launch_openapi_preserves_request_fields_and_successful_responses() {
        let spec = serde_json::to_value(build_openapi_spec()).expect("OpenAPI JSON");
        let schemas = &spec["components"]["schemas"];
        for (suffix, request_name, status, response_name) in [
            (
                "/preview",
                "BrowserLaunchRequestBody",
                "200",
                "BrowserRunPreviewResponse",
            ),
            (
                "",
                "BrowserCreateRunRequestBody",
                "201",
                "BrowserRunDetailBaseResponse",
            ),
            (
                "/prepare-and-start",
                "BrowserPrepareRunRequestBody",
                "201",
                "BrowserRunDetailBaseResponse",
            ),
        ] {
            let path = format!("/api/v1/labs/{{lab_id}}/runs{suffix}");
            let operation = &spec["paths"][&path]["post"];
            assert_eq!(
                operation["requestBody"]["content"]["application/json"]["schema"]["$ref"],
                format!("#/components/schemas/{request_name}")
            );
            assert_eq!(
                operation["responses"][status]["content"]["application/json"]["schema"]["$ref"],
                format!("#/components/schemas/{response_name}")
            );
            let request = &schemas[request_name];
            assert_eq!(request["additionalProperties"], false);
            assert_eq!(request["examples"].as_array().unwrap().len(), 1);
            assert_eq!(
                request["properties"].get("upload_code_bundle").is_some(),
                suffix == "/prepare-and-start"
            );
            if suffix == "/prepare-and-start" {
                assert_eq!(
                    request["properties"]["upload_code_bundle"]["default"],
                    false
                );
            }
            for field in [
                "workflow",
                "inputs",
                "run_profile",
                "name",
                "idempotency_key",
                "launch_transcript_id",
            ] {
                assert!(
                    request["properties"].get(field).is_some(),
                    "{path} missing {field}"
                );
                assert!(
                    request["properties"][field].get("default").is_none(),
                    "{path} must not turn omitted {field} into an explicit null"
                );
            }
            let required = request["required"].as_array().expect("required fields");
            assert!(required.contains(&serde_json::json!("workflow")));
            assert_eq!(
                required.contains(&serde_json::json!("idempotency_key")),
                suffix != "/preview"
            );

            let example = &request["examples"][0];
            if suffix == "/prepare-and-start" {
                use crate::runs_browser::create::request::BrowserPrepareRunRequestBody;

                let decode = serde_json::from_value::<BrowserPrepareRunRequestBody>;
                assert!(
                    !decode(example.clone())
                        .unwrap()
                        .publication
                        .upload_code_bundle
                );
                let mut with_bundle = example.clone();
                with_bundle["upload_code_bundle"] = serde_json::json!(true);
                assert!(
                    decode(with_bundle.clone())
                        .unwrap()
                        .publication
                        .upload_code_bundle
                );
                with_bundle["upload_code_bundle"] = serde_json::json!("true");
                assert!(decode(with_bundle).is_err());
                let mut unknown = example.clone();
                unknown["unrecognized_option"] = serde_json::json!(true);
                assert!(decode(unknown).is_err());
            }
            let inputs = crate::runs_browser::create::runtime_inputs::decode_run_inputs(example)
                .expect("documented runtime inputs");
            let provenance = crate::runs_browser::create::request::browser_provenance(example)
                .expect("documented launch provenance");
            crate::runs_browser::create::request::decode_launch_request(
                example, inputs, None, provenance, None,
            )
            .expect("documented example matches launch decoding");
        }
        assert_eq!(
            schemas["RootWorkflowSelector"]["anyOf"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
        assert!(schemas["BrowserRunDetailBaseResponse"]["properties"]
            .get("launch_source")
            .is_some());
        assert_eq!(
            spec["paths"]["/api/v1/labs/{lab_id}/runs"]["get"]["responses"]["200"]["content"]
                ["application/json"]["schema"]["$ref"],
            "#/components/schemas/BrowserRunListResponse"
        );
    }

    #[test]
    fn openapi_spec_has_complete_request_and_response_schemas() {
        let spec = serde_json::to_value(build_openapi_spec()).expect("OpenAPI JSON");
        let schemas = spec["components"]["schemas"]
            .as_object()
            .expect("components.schemas");
        let paths = spec["paths"].as_object().expect("paths");
        let mut violations = Vec::new();

        for (path, methods) in paths {
            let Some(methods) = methods.as_object() else {
                continue;
            };
            for (method, op) in methods {
                let Some(op) = op.as_object() else {
                    continue;
                };
                let label = format!("{} {path}", method.to_uppercase());
                if let Some(req_schema) = op
                    .get("requestBody")
                    .and_then(|rb| rb.pointer("/content/application~1json/schema"))
                {
                    if req_schema.as_object().is_some_and(|obj| obj.is_empty()) {
                        violations.push(format!("{label}: empty JSON requestBody schema"));
                    }
                    if let Some(reference) = req_schema.get("$ref").and_then(Value::as_str) {
                        let name = reference.trim_start_matches("#/components/schemas/");
                        if !schemas.contains_key(name) {
                            violations
                                .push(format!("{label}: unresolved request $ref {reference}"));
                        }
                    }
                }
                let responses = op
                    .get("responses")
                    .and_then(Value::as_object)
                    .expect("operation responses");
                let mut has_2xx = false;
                for (status, response) in responses {
                    if !status.starts_with('2') {
                        continue;
                    }
                    has_2xx = true;
                    if let Some(resp_schema) = response.pointer("/content/application~1json/schema")
                    {
                        if resp_schema.as_object().is_some_and(|obj| obj.is_empty()) {
                            violations
                                .push(format!("{label} ({status}): empty JSON response schema"));
                        }
                        if let Some(reference) = resp_schema.get("$ref").and_then(Value::as_str) {
                            let name = reference.trim_start_matches("#/components/schemas/");
                            if !schemas.contains_key(name) {
                                violations.push(format!(
                                    "{label} ({status}): unresolved response $ref {reference}"
                                ));
                            }
                        }
                    }
                }
                if !has_2xx {
                    violations.push(format!("{label}: missing 2xx response"));
                }
            }
        }

        assert!(
            violations.is_empty(),
            "OpenAPI schema completeness violations:\n{}",
            violations.join("\n")
        );
    }

    #[test]
    fn openapi_spec_covers_all_public_domains() {
        let spec = build_openapi_spec();
        let paths = spec.paths.expect("paths present");
        let mut tags = BTreeSet::new();
        for (path, item) in &paths.paths {
            let aide::openapi::ReferenceOr::Item(path_item) = item else {
                panic!("unexpected $ref for path {path}");
            };
            for op in [
                &path_item.get,
                &path_item.post,
                &path_item.put,
                &path_item.patch,
                &path_item.delete,
            ]
            .into_iter()
            .flatten()
            {
                for tag in &op.tags {
                    tags.insert(tag.as_str());
                }
            }
        }
        for expected_tag in [
            "Identity",
            "Labs",
            "Runs",
            "Sessions",
            "Workspaces",
            "Artifacts",
            "Compute",
            "Notes",
            "Models",
            "Gates",
            "Events",
            "Credentials",
        ] {
            assert!(
                tags.contains(expected_tag),
                "missing OpenAPI tag {expected_tag}; present tags: {tags:?}"
            );
        }
    }

    #[test]
    fn openapi_every_operation_declares_id_tag_summary_and_security() {
        let spec = build_openapi_spec();
        let paths = spec.paths.expect("paths present");
        let mut seen_ids = BTreeSet::new();
        for (path, item) in &paths.paths {
            let aide::openapi::ReferenceOr::Item(path_item) = item else {
                panic!("unexpected $ref for path {path}");
            };
            for (method, op) in [
                ("GET", &path_item.get),
                ("POST", &path_item.post),
                ("PUT", &path_item.put),
                ("PATCH", &path_item.patch),
                ("DELETE", &path_item.delete),
            ] {
                let Some(op) = op else { continue };
                let id = op
                    .operation_id
                    .as_deref()
                    .filter(|id| !id.trim().is_empty())
                    .unwrap_or_else(|| panic!("{method} {path} missing operation_id"));
                assert!(
                    seen_ids.insert(id.to_owned()),
                    "duplicate OpenAPI operation_id {id}"
                );
                assert!(!op.tags.is_empty(), "{method} {path} missing tag");
                assert!(
                    op.summary
                        .as_deref()
                        .is_some_and(|summary| !summary.trim().is_empty()),
                    "{method} {path} missing summary"
                );
                assert!(
                    op.security.iter().any(|req| req.contains_key("bearerAuth")),
                    "{method} {path} missing bearerAuth security requirement"
                );
            }
        }
        assert!(
            seen_ids.len() >= 50,
            "expected comprehensive public API coverage (>= 50 operations), found {}",
            seen_ids.len()
        );
    }

    #[test]
    fn openapi_excludes_admin_auth_and_internal_routes() {
        let spec = build_openapi_spec();
        let paths = spec.paths.expect("paths present");
        for forbidden_prefix in [
            "/api/admin",
            "/api/auth/",
            "/v1/data-plane",
            "/api/compute/enroll",
            "/api/inspector-proxy",
            "/metrics",
            "/api/labs/{lab_id}/credentials/secrets/resolve",
        ] {
            for path in paths.paths.keys() {
                assert!(
                    !path.starts_with(forbidden_prefix),
                    "internal/admin path {path} leaked into public OpenAPI spec"
                );
            }
        }
    }

    #[test]
    fn openapi_json_rendering_is_deterministic() {
        let first = render_openapi_json().expect("first render");
        let second = render_openapi_json().expect("second render");
        assert_eq!(first, second);
    }

    #[tokio::test]
    async fn live_openapi_json_endpoint_serves_canonical_spec() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt;

        let response = crate::http::router()
            .oneshot(
                Request::builder()
                    .uri("/openapi.json")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("GET /openapi.json");
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 10 * 1024 * 1024)
            .await
            .expect("body bytes");
        assert_eq!(
            std::str::from_utf8(&body).expect("utf8"),
            render_openapi_json().expect("canonical spec")
        );
    }

    #[test]
    fn openapi_spec_supports_dynamic_server_url() {
        let rendered =
            render_openapi_json_for_server("https://core.internal:8000").expect("render");
        let parsed: Value = serde_json::from_str(&rendered).expect("valid json");
        assert_eq!(
            parsed["servers"][0]["url"].as_str(),
            Some("https://core.internal:8000")
        );
    }

    #[test]
    fn openapi_all_public_paths_are_under_api_v1() {
        let spec = build_openapi_spec();
        let paths = spec.paths.expect("paths present");
        assert!(!paths.paths.is_empty());
        for path in paths.paths.keys() {
            assert!(
                path.starts_with("/api/v1/"),
                "public OpenAPI path {path} must be versioned under /api/v1/"
            );
        }
    }
}
