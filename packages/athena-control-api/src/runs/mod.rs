mod admission;
mod errors;
pub(crate) mod io;
mod responses;
mod types;

#[cfg(test)]
mod tests;

use crate::ApplicationError;

use athena_core_control_service::store::PgCoreControlStore;
use axum::{extract::State, http::HeaderMap, routing::get, Json, Router};

use crate::auth::AuthConfig;

use self::{
    responses::{browser_run_debug_response, browser_run_node_artifact_rows_response},
    types::{BrowserRunDebugResponse, BrowserRunNodeArtifactsResponse, RunDiagnosticRouteState},
};
use crate::runs_browser::projections::{
    browser_run_attempts_response, BrowserRunNodeProjectionResponse,
};

pub const MODULE_OWNER: &str = "browser run diagnostic projections";

pub fn routes(
    store: PgCoreControlStore,
    auth: AuthConfig,
    data_plane: crate::data_plane::DataPlaneState,
) -> Router {
    let state = RunDiagnosticRouteState {
        store,
        auth,
        data_plane,
    };
    Router::new()
        .route("/api/runs/:run_id/debug", get(debug_run))
        .route("/api/runs/:run_id/attempts", get(get_run_attempts))
        .route(
            "/api/runs/:run_id/attempts/:attempt_id/io",
            get(io::get_attempt_io),
        )
        .route(
            "/api/runs/:run_id/nodes/:node_id/artifacts",
            get(get_run_node_artifacts),
        )
        .with_state(state)
}

async fn debug_run(
    State(state): State<RunDiagnosticRouteState>,
    headers: HeaderMap,
    crate::ApiPath(run_id): crate::ApiPath<String>,
) -> Result<Json<BrowserRunDebugResponse>, ApplicationError> {
    let run_id = admission::admit_run_read(&state, &headers, &run_id).await?;
    let diagnostics = state
        .store
        .get_run_diagnostics(run_id)
        .await
        .map_err(errors::store_error)?;
    Ok(Json(browser_run_debug_response(diagnostics)))
}

pub(crate) use types::BrowserRunDebugAttemptResponse;

pub(crate) fn attempt_diagnostics(
    attempt: athena_core_control_service::store::AttemptProjectionRow,
) -> Result<BrowserRunDebugAttemptResponse, ApplicationError> {
    Ok(responses::browser_run_debug_attempt_response(
        attempt.try_into().map_err(errors::store_error)?,
    ))
}

async fn get_run_attempts(
    State(state): State<RunDiagnosticRouteState>,
    headers: HeaderMap,
    crate::ApiPath(run_id): crate::ApiPath<String>,
) -> Result<Json<Vec<BrowserRunNodeProjectionResponse>>, ApplicationError> {
    let run_id = admission::admit_run_read(&state, &headers, &run_id).await?;
    let attempts = state
        .store
        .get_run_attempts(run_id)
        .await
        .map_err(errors::store_error)?;
    Ok(Json(browser_run_attempts_response(attempts)))
}

async fn get_run_node_artifacts(
    State(state): State<RunDiagnosticRouteState>,
    headers: HeaderMap,
    crate::ApiPath((run_id, node_id)): crate::ApiPath<(String, String)>,
) -> Result<Json<BrowserRunNodeArtifactsResponse>, ApplicationError> {
    let run_id = admission::admit_run_read(&state, &headers, &run_id).await?;
    let artifacts = state
        .store
        .get_run_node_artifacts(run_id, &node_id)
        .await
        .map_err(errors::store_error)?;
    Ok(Json(browser_run_node_artifact_rows_response(artifacts)))
}
