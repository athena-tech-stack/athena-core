use crate::ApplicationError;

use axum::http::HeaderMap;
use uuid::Uuid;

use crate::auth::{authenticate_human_user, AuthenticatedUser};

use super::{
    errors::{bad_request_error, store_error},
    types::RunDiagnosticRouteState,
};

pub(super) async fn authenticate(
    state: &RunDiagnosticRouteState,
    headers: &HeaderMap,
) -> Result<AuthenticatedUser, ApplicationError> {
    authenticate_human_user(state.store.pool(), &state.auth, headers)
        .await
        .map_err(ApplicationError::from)
}

fn parse_run_id(value: &str) -> Result<Uuid, ApplicationError> {
    Uuid::parse_str(value).map_err(|_| bad_request_error("run_id must be a UUID"))
}

pub(super) async fn admit_run_read(
    state: &RunDiagnosticRouteState,
    headers: &HeaderMap,
    raw_run_id: &str,
) -> Result<Uuid, ApplicationError> {
    let run_id = parse_run_id(raw_run_id)?;
    let principal = authenticate(state, headers).await?;
    athena_core_control_service::store::lab_access::require_runs_access(
        state.store.pool(),
        state.store.authorization(),
        &[run_id],
        principal.user_id,
        athena_core_control::LabAction::ViewRuns,
    )
    .await
    .map_err(store_error)?;
    Ok(run_id)
}
