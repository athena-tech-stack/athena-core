mod application_error;
pub mod json;
use athena_core_control_service::store::PgCoreControlStore;
use axum::{routing::get, Json, Router};
pub use json::{ApiForm, ApiJson, ApiPath, ApiQuery, OptionalApiJson};
use serde::Serialize;

use crate::{
    architecture::{target_topology, PlaneKind},
    auth::AuthConfig,
    domains::domain_modules,
    invariants::{SESSION_SURFACE_INVARIANTS, WORKFLOW_PAYLOAD_INVARIANTS},
    runs,
};

pub const MODULE_OWNER: &str = "Rust control/API HTTP and JSON/OpenAPI edge";

/// The native `/metrics` endpoint (Prometheus text), served by the Rust edge.
/// Public access is denied at the Hosted ingress boundary; the endpoint itself
/// remains available to the in-cluster Managed Prometheus collector.
fn metrics_route(pool: sqlx::PgPool) -> Router {
    Router::new()
        .route("/metrics", get(metrics_endpoint))
        .with_state(pool)
}

async fn metrics_endpoint(
    axum::extract::State(pool): axum::extract::State<sqlx::PgPool>,
) -> axum::response::Response {
    use axum::response::IntoResponse;
    let version = crate::PACKAGE_VERSION;
    let mut body = format!(
        "# HELP athena_control_api_build_info Build metadata for the Rust control-api edge.\n\
         # TYPE athena_control_api_build_info gauge\n\
         athena_control_api_build_info{{version=\"{version}\"}} 1\n{}",
        crate::edge::middleware::metrics::render(),
    );
    crate::edge::middleware::metrics::render_pool(&mut body, &pool);
    (
        [(
            axum::http::header::CONTENT_TYPE,
            "text/plain; version=0.0.4",
        )],
        body,
    )
        .into_response()
}
#[derive(Debug, Serialize)]
pub struct VersionResponse {
    pub service: &'static str,
    pub version: &'static str,
}

#[derive(Debug, Serialize)]
pub struct ArchitectureResponse {
    pub durable_truth: &'static str,
    pub live_flow: &'static str,
    pub large_payloads: &'static str,
    pub internal_contracts: Vec<&'static str>,
    pub planes: Vec<PlaneResponse>,
    pub domains: Vec<DomainResponse>,
    pub session_surface_invariants: Vec<&'static str>,
    pub workflow_payload_invariants: Vec<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct PlaneResponse {
    pub kind: &'static str,
    pub name: &'static str,
    pub owns: Vec<&'static str>,
    pub must_not_own: Vec<&'static str>,
}

#[derive(Debug, Serialize)]
pub struct DomainResponse {
    pub name: &'static str,
    pub rust_module: &'static str,
    pub owns: Vec<&'static str>,
}

pub fn router() -> Router {
    metadata_routes().merge(crate::health_routes::basic_route::<()>())
}

fn metadata_routes() -> Router {
    metadata_routes_for_server(None)
}

fn metadata_routes_for_server(public_server_url: Option<String>) -> Router {
    let cached = std::sync::Arc::new((public_server_url, std::sync::OnceLock::<String>::new()));
    Router::new()
        .route("/api/version", get(version))
        .route("/api/architecture", get(architecture))
        .route("/openapi.json", get(openapi_json))
        .with_state(cached)
}

async fn openapi_json(
    axum::extract::State(state): axum::extract::State<
        std::sync::Arc<(Option<String>, std::sync::OnceLock<String>)>,
    >,
) -> impl axum::response::IntoResponse {
    let server_url = state
        .0
        .as_deref()
        .unwrap_or(crate::openapi::DEFAULT_OPENAPI_SERVER_URL);
    let body = state
        .1
        .get_or_init(|| {
            crate::openapi::render_openapi_json_for_server(server_url)
                .expect("OpenAPI spec must serialize")
        })
        .clone();
    (
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
}

pub fn router_with_modules(
    store: PgCoreControlStore,
    data_plane: crate::data_plane::DataPlaneState,
) -> Router {
    router()
        .merge(crate::data_plane::routes(data_plane.clone()))
        .merge(crate::data_plane::artifact_access_routes(store, data_plane))
}

fn public_browser_routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    data_plane: crate::data_plane::DataPlaneState,
) -> Router {
    runs::routes(store.clone(), auth.clone(), data_plane.clone()).merge(
        crate::credentials::internal_routes(store, auth, data_plane.credential_cipher()),
    )
}

fn public_run_api_services(
    reference_urls: athena_core_control::references::ReferenceUrls,
    launch_services: crate::run_api::launch::RunLaunchServices,
    auth: AuthConfig,
    data_plane: crate::data_plane::DataPlaneState,
) -> crate::run_api::RunGrpcServices {
    let execution_claim_lease_ttl_seconds = launch_services.attachment_claim_lease_ttl_seconds;
    let application = crate::run_api::RunApplication::new(
        launch_services,
        data_plane,
        reference_urls,
        auth.secret_key.clone(),
    );
    crate::run_api::grpc_services(application, auth, execution_claim_lease_ttl_seconds)
}

/// Register the canonical Repo, Session, and Agent services on the shared Tonic
/// route set without introducing an independently merged fallback router.
fn with_session_grpc_services(
    router: Router,
    application: crate::session_api::SessionApplication,
    auth: AuthConfig,
    config: &crate::config::CoreConfig,
) -> Router {
    use tower::Layer;

    let services = crate::session_api::grpc_services(
        application,
        auth,
        config.runtime.execution_claim_lease_ttl_seconds,
    );
    let grpc_web = tonic_web::GrpcWebLayer::new();
    tonic::service::Routes::from(router)
        .add_service(grpc_web.clone().layer(services.repo))
        .add_service(grpc_web.clone().layer(services.inference))
        .add_service(grpc_web.clone().layer(services.session))
        .add_service(grpc_web.layer(services.agent))
        .into_axum_router()
}

/// Register every public Run and BlockWorker gRPC service on one Axum router.
///
/// Tonic routers carry an `UNIMPLEMENTED` fallback, so independently
/// converting and merging them panics once more than one typed service group
/// is present. The HTTP composition root owns a single Tonic route set instead.
pub fn with_run_and_block_worker_grpc_services(
    router: Router,
    services: crate::run_api::RunGrpcServices,
    block_worker: crate::compute_actions::BlockWorkerGrpcAdapter,
) -> Router {
    use tower::Layer;

    let grpc_web = tonic_web::GrpcWebLayer::new();
    tonic::service::Routes::from(router)
        .add_service(grpc_web.clone().layer(services.run))
        .add_service(grpc_web.clone().layer(services.events))
        .add_service(grpc_web.layer(services.profiles))
        .add_service(crate::compute_actions::block_worker_service(block_worker))
        .into_axum_router()
}

/// Register the native bidirectional endpoint service on an existing listener
/// without introducing a second Tonic fallback router.
pub fn with_endpoint_gateway_service(
    router: Router,
    gateway: crate::endpoint_transport::EndpointGateway,
) -> Router {
    tonic::service::Routes::from(router)
        .add_service(crate::endpoint_transport::endpoint_gateway_service(gateway))
        .into_axum_router()
}

/// Native browser/API routes plus the typed endpoint gateway.
pub(crate) fn native_edge_routes(
    tool_application: crate::tool_application::ToolApplication,
    store: PgCoreControlStore,
    runtime_state: athena_runtime_plane_service::state::RuntimePlaneState,
    edition: crate::edition::EditionExtension,
    worker_gateway: crate::runtime::RuntimeWorkerGateway,
    response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    auth: AuthConfig,
    runtime_worker_required: bool,
    config: std::sync::Arc<crate::config::CoreConfig>,
    data_plane: crate::data_plane::DataPlaneState,
    endpoint_gateway: crate::endpoint_transport::EndpointGateway,
) -> Router {
    let session_application = tool_application.sessions.clone();
    let launch_services = tool_application.launch_services.clone();
    let reference_urls = athena_core_control::references::ReferenceUrls::new(&config.frontend_url)
        .expect("validated frontend URL");
    let run_services = public_run_api_services(
        reference_urls.clone(),
        launch_services.clone(),
        auth.clone(),
        data_plane.clone(),
    );
    let block_worker = crate::compute_actions::BlockWorkerGrpcAdapter::new(
        store.clone(),
        runtime_state.clone(),
        edition.clone(),
        data_plane.clone(),
        config.runtime.execution_claim_lease_ttl_seconds,
    );
    let public_api_deps = crate::openapi::PublicApiDeps {
        store: store.clone(),
        runtime_state: runtime_state.clone(),
        auth: auth.clone(),
        edition: edition.clone(),
        managed_upload_url_expiry: config.runtime.managed_artifact_upload_url_expiry,
        inference: config.inference.clone(),
        credential_cipher: data_plane.credential_cipher(),
        reference_urls,
        launch_services: launch_services.clone(),
        worker_gateway: worker_gateway.clone(),
        response_waiters: response_waiters.clone(),
        session_application: session_application.clone(),
    };
    let router = metadata_routes_for_server(Some(config.public_server_url.clone()))
        .merge(crate::openapi::public_api_router(public_api_deps))
        .merge(crate::mcp::routes(tool_application, &config))
        .merge(public_browser_routes(
            store.clone(),
            auth.clone(),
            data_plane.clone(),
        ))
        .merge(metrics_route(store.pool().clone()))
        .merge(crate::data_plane::artifact_transport_routes(
            store.clone(),
            data_plane.clone(),
            auth.clone(),
        ))
        .merge(crate::labs_read::internal_routes(
            store.clone(),
            runtime_state.clone(),
            auth.clone(),
        ))
        .merge(crate::rbac_routes::internal_routes(
            store.clone(),
            auth.clone(),
        ))
        .merge(crate::sessions_read::internal_routes(
            store.clone(),
            auth.clone(),
            worker_gateway.clone(),
            runtime_state.clone(),
            response_waiters.clone(),
            session_application.clone(),
        ))
        .merge(crate::overlay_inspectors::routes(
            store.clone(),
            auth.clone(),
        ))
        .merge(crate::workspaces_control::routes(
            store.clone(),
            auth.clone(),
            runtime_state.clone(),
        ))
        .merge(crate::artifacts_write::delete_routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
            data_plane.clone(),
            config.public_server_url.clone(),
        ))
        .merge(crate::artifacts_write::routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
            data_plane.clone(),
            config.public_server_url.clone(),
        ))
        .merge(crate::inspector_bundles::routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
            data_plane.clone(),
        ))
        .merge(crate::code_bundles::routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
            data_plane.clone(),
        ))
        .merge(crate::compute::management_routes(
            store.clone(),
            auth.clone(),
            runtime_state.clone(),
        ))
        .merge(crate::compute::enrollment_routes(
            store.clone(),
            runtime_state.clone(),
            edition.clone(),
            auth.clone(),
            config.frontend_url.clone(),
        ))
        .merge(crate::auth_routes::routes(store.clone(), auth.clone()))
        .merge(crate::auth_routes::config_routes(
            store.clone(),
            edition.clone(),
            auth.clone(),
            &config.oidc_providers,
            config.public_server_url.clone(),
        ))
        .merge(crate::oidc::routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
            crate::oidc::OidcRouteConfig::from_core(&config),
        ))
        .merge(crate::auth_routes::login_session_routes(
            store.clone(),
            auth.clone(),
            config.frontend_url.clone(),
        ))
        .merge(crate::auth_routes::compute_endpoint_auth_routes(
            store.clone(),
            auth.clone(),
        ))
        .merge(crate::auth_routes::register_routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
            config.frontend_url.clone(),
            config.email.clone(),
        ))
        .merge(crate::auth_routes::refresh_routes(
            store.clone(),
            auth.clone(),
        ))
        .merge(crate::health_routes::routes(
            Some(store.clone()),
            worker_gateway.clone(),
            runtime_worker_required,
            config.endpoint_release_base_url.clone(),
        ))
        .merge(crate::inspector_proxy::bootstrap_routes(
            store.clone(),
            auth.clone(),
            config.inspector_origin.clone(),
        ))
        .merge(crate::inspector_proxy::asset_routes(
            store.clone(),
            auth.clone(),
            data_plane.clone(),
        ))
        .merge(crate::discovery::routes(
            store.clone(),
            runtime_state.clone(),
            auth.clone(),
            response_waiters.clone(),
        ))
        .merge(crate::session_attachments::intake_routes(
            store.clone(),
            auth.clone(),
            session_application.clone(),
        ))
        .merge(crate::session_attachments::command_routes(
            store.clone(),
            auth.clone(),
            runtime_state.clone(),
            response_waiters.clone(),
            worker_gateway.clone(),
        ))
        .merge(crate::session_attachments::routes(
            store.clone(),
            auth.clone(),
            runtime_state.clone(),
            response_waiters.clone(),
            session_application.clone(),
        ))
        .merge(crate::session_web_tools::routes(
            store.clone(),
            auth.clone(),
            config.web_search.clone(),
        ))
        .merge(crate::session_image_tools::routes(
            store.clone(),
            auth.clone(),
            runtime_state.clone(),
            response_waiters.clone(),
            config.runtime.execution_claim_lease_ttl_seconds,
        ))
        .merge(crate::usage_reads::routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
        ))
        .merge(crate::teams::invite_routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
            config.frontend_url.clone(),
            config.email.clone(),
        ))
        .merge(crate::teams::routes(
            store.clone(),
            auth.clone(),
            edition.clone(),
        ))
        .merge(crate::runs_browser::bulk_routes(
            store.clone(),
            auth.clone(),
            runtime_state.clone(),
        ))
        .merge(crate::references::routes(
            store.clone(),
            auth.clone(),
            athena_core_control::references::ReferenceUrls::new(&config.frontend_url)
                .expect("validated frontend URL"),
        ))
        .merge(crate::runs_browser::internal_read_routes(
            store.clone(),
            auth.clone(),
            runtime_state.clone(),
        ));
    let router = with_run_and_block_worker_grpc_services(router, run_services, block_worker);
    let notifications = crate::notifications::grpc_service(
        store.clone(),
        runtime_state.clone(),
        auth.clone(),
        config.runtime.interactive_connection_capacity,
    );
    let router = {
        use tower::Layer;
        tonic::service::Routes::from(router)
            .add_service(tonic_web::GrpcWebLayer::new().layer(notifications))
            .into_axum_router()
    };
    let router = with_session_grpc_services(router, session_application, auth, &config);
    with_endpoint_gateway_service(router, endpoint_gateway)
}

async fn version() -> Json<VersionResponse> {
    Json(VersionResponse {
        service: "athena-control-api",
        version: crate::PACKAGE_VERSION,
    })
}

async fn architecture() -> Json<ArchitectureResponse> {
    let topology = target_topology();
    Json(ArchitectureResponse {
        durable_truth: topology.durable_truth,
        live_flow: topology.live_flow,
        large_payloads: topology.large_payloads,
        internal_contracts: topology.internal_contracts.to_vec(),
        planes: topology
            .planes
            .iter()
            .map(|plane| PlaneResponse {
                kind: plane_kind_wire(plane.kind),
                name: plane.name,
                owns: plane.owns.to_vec(),
                must_not_own: plane.must_not_own.to_vec(),
            })
            .collect(),
        domains: domain_modules()
            .iter()
            .map(|domain| DomainResponse {
                name: domain.name,
                rust_module: domain.rust_module,
                owns: domain.owns.to_vec(),
            })
            .collect(),
        session_surface_invariants: SESSION_SURFACE_INVARIANTS.to_vec(),
        workflow_payload_invariants: WORKFLOW_PAYLOAD_INVARIANTS.to_vec(),
    })
}

fn plane_kind_wire(kind: PlaneKind) -> &'static str {
    match kind {
        PlaneKind::ControlApi => "control_api",
        PlaneKind::RuntimeGateway => "runtime_gateway",
        PlaneKind::RustEndpointRuntime => "rust_endpoint_runtime",
        PlaneKind::PythonWorker => "python_worker",
    }
}

#[cfg(test)]
mod tests {
    use axum::{
        body::{to_bytes, Body},
        http::{Request, StatusCode},
    };
    use serde_json::Value;
    use tower::ServiceExt;

    use super::router;

    async fn get_json(path: &str) -> (StatusCode, Value) {
        let response = router()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("response");
        let status = response.status();
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value = serde_json::from_slice(&body).expect("json body");
        (status, value)
    }

    #[tokio::test]
    async fn health_route_identifies_rust_control_api_backend() {
        let (status, value) = get_json("/health").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(value["status"], "healthy");
        assert!(value["timestamp"].is_string());
        assert!(value["version"].is_string());
    }

    #[tokio::test]
    async fn metrics_endpoint_serves_prometheus_build_info() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(10)
            .connect_lazy("postgres://localhost/metrics_test")
            .expect("lazy pool");
        let response = super::metrics_route(pool)
            .oneshot(
                Request::builder()
                    .uri("/metrics")
                    .body(Body::empty())
                    .expect("request"),
            )
            .await
            .expect("metrics response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let text = String::from_utf8(body.to_vec()).expect("utf8");
        assert!(text.contains("# TYPE athena_control_api_build_info gauge"));
        assert!(text.contains("athena_control_api_build_info{version="));
        assert!(text.contains("# TYPE athena_transcript_drivers_active gauge"));
        assert!(text.contains("# TYPE athena_transcript_claims_admitted_total counter"));
        assert!(text.contains("# TYPE athena_transcript_team_capacity_waits_total counter"));
        assert!(text.contains("# TYPE athena_realtime_capacity_rejections_total counter"));
        assert!(text.contains("# TYPE athena_tool_executions_active gauge"));
        assert!(text.contains("# TYPE athena_tool_executions_waiting gauge"));
        assert!(text.contains("athena_db_pool_connections 0\n"));
        assert!(text.contains("athena_db_pool_connections_idle 0\n"));
        assert!(text.contains("athena_db_pool_connections_in_use 0\n"));
        assert!(text.contains("athena_db_pool_connections_max 10\n"));
    }

    #[tokio::test]
    async fn architecture_route_exposes_runtime_contracts_and_active_ownership() {
        let (status, value) = get_json("/api/architecture").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(value["durable_truth"], "Postgres");
        assert!(value["internal_contracts"]
            .as_array()
            .expect("contracts")
            .iter()
            .any(|item| item == "athena.runtime.worker.v1"));
        assert!(value["domains"]
            .as_array()
            .expect("domains")
            .iter()
            .all(|domain| {
                let object = domain.as_object().expect("domain object");
                object.contains_key("name")
                    && object.contains_key("rust_module")
                    && object.contains_key("owns")
                    && object.len() == 3
            }));
        assert!(value["session_surface_invariants"]
            .as_array()
            .expect("invariants")
            .iter()
            .any(|item| item == "every run is lab-owned"));
        assert!(value["session_surface_invariants"]
            .as_array()
            .expect("invariants")
            .iter()
            .any(|item| item == "launch_source is typed immutable source provenance"));
    }
}
