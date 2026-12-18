//! The public health family — the shell's simplest surface, native: the
//! basic health, liveness, the DB-pinged readiness, and the endpoint release
//! descriptor used by installed endpoint binaries during startup updates.

use athena_core_control_service::store::PgCoreControlStore;
use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
    Json, Router,
};
use serde_json::{json, Value};

pub const MODULE_OWNER: &str = "health";

#[derive(Clone)]
struct HealthState {
    store: Option<PgCoreControlStore>,
    worker_gateway: crate::runtime::RuntimeWorkerGateway,
    runtime_worker_required: bool,
    endpoint_release_base_url: String,
}

pub fn routes(
    store: Option<PgCoreControlStore>,
    worker_gateway: crate::runtime::RuntimeWorkerGateway,
    runtime_worker_required: bool,
    endpoint_release_base_url: String,
) -> Router {
    basic_route::<HealthState>()
        .route("/health/live", get(liveness))
        .route("/health/ready", get(readiness))
        .route("/health/endpoint-release", get(endpoint_release))
        .with_state(HealthState {
            store,
            worker_gateway,
            runtime_worker_required,
            endpoint_release_base_url,
        })
}

/// The one basic-health route declaration, reused by the internal listener and
/// the public health family so its path and payload cannot drift.
pub(crate) fn basic_route<S>() -> Router<S>
where
    S: Clone + Send + Sync + 'static,
{
    Router::new().route("/health", get(health_check))
}

/// The basic health check (health_check parity): status + timestamp + version.
/// axum answers HEAD from the GET handler, matching the Python api_route.
async fn health_check() -> Json<Value> {
    Json(json!({
        "status": "healthy",
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "version": crate::PACKAGE_VERSION,
    }))
}

async fn liveness() -> Json<Value> {
    Json(json!({ "status": "alive" }))
}

async fn readiness(State(state): State<HealthState>) -> Response {
    let db_status = match &state.store {
        Some(store) => match sqlx::query_scalar!(r#"SELECT 1 AS "value!""#)
            .fetch_one(store.pool())
            .await
        {
            Ok(_) => "connected",
            Err(_) => "disconnected",
        },
        None => "unknown",
    };
    let connected_workers = state.worker_gateway.connected_worker_count().await;
    let worker_ready = runtime_worker_ready(state.runtime_worker_required, connected_workers);
    let worker_status = if connected_workers > 0 {
        "connected"
    } else if state.runtime_worker_required {
        "disconnected"
    } else {
        "optional"
    };
    let payload = json!({
        "status": if db_status == "connected" && worker_ready { "ready" } else { "not_ready" },
        "database": db_status,
        "runtime_worker": {
            "status": worker_status,
            "required": state.runtime_worker_required,
            "connected_workers": connected_workers,
        },
    });
    if db_status == "connected" && worker_ready {
        Json(payload).into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, Json(payload)).into_response()
    }
}

fn runtime_worker_ready(required: bool, connected_workers: usize) -> bool {
    !required || connected_workers > 0
}

async fn endpoint_release(State(state): State<HealthState>) -> Json<Value> {
    let version = crate::PACKAGE_VERSION;
    Json(endpoint_release_value(
        version,
        state.endpoint_release_base_url.trim_end_matches('/'),
    ))
}

fn endpoint_release_value(version: &str, release_base_url: &str) -> Value {
    let release_manifest_url = format!("{release_base_url}/{version}/release.json");
    json!({
        "version": version,
        "release_base_url": release_base_url,
        "release_manifest_url": release_manifest_url,
    })
}

#[cfg(test)]
mod tests {
    use super::{endpoint_release_value, runtime_worker_ready};

    #[test]
    fn endpoint_release_points_at_the_servers_release_manifest() {
        let release = endpoint_release_value("1.2.3", "https://releases.example.test");
        assert_eq!(release["version"], "1.2.3");
        assert_eq!(
            release["release_manifest_url"],
            "https://releases.example.test/1.2.3/release.json"
        );
    }

    #[test]
    fn required_runtime_worker_fails_closed() {
        assert!(!runtime_worker_ready(true, 0));
        assert!(runtime_worker_ready(true, 1));
        assert!(runtime_worker_ready(false, 0));
    }
}
