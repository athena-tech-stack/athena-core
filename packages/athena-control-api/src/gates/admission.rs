use crate::ApplicationError;

use athena_core_control_service::store::GateProjectionRow;
use axum::http::{HeaderMap, StatusCode};
use uuid::Uuid;

use crate::auth::{authenticate_api_caller, authorize_api_runs_action, AuthenticatedPrincipal};

use super::{
    errors::{app_error, store_error},
    types::GateRouteState,
};

pub(super) async fn authenticate(
    state: &GateRouteState,
    auth: &crate::auth::AuthConfig,
    headers: &HeaderMap,
) -> Result<AuthenticatedPrincipal, ApplicationError> {
    authenticate_api_caller(state.store.pool(), auth, headers)
        .await
        .map_err(ApplicationError::from)
}

pub(super) async fn verify_run_read_access_for_principal(
    state: &GateRouteState,
    run_id: Uuid,
    principal: &AuthenticatedPrincipal,
    action: athena_core_control::LabAction,
) -> Result<Uuid, ApplicationError> {
    let (_, user_id) =
        authorize_api_runs_action(&state.store, principal, &[run_id], action).await?;
    Ok(user_id)
}

pub(crate) async fn browser_gate_for_run(
    state: &GateRouteState,
    run_id: Uuid,
    gate_id: Uuid,
) -> Result<GateProjectionRow, ApplicationError> {
    let gate = state.store.get_gate(gate_id).await.map_err(store_error)?;
    if gate.run_id != run_id {
        return Err(app_error(
            StatusCode::NOT_FOUND,
            format!("Gate {gate_id} was not found"),
        ));
    }
    Ok(gate)
}
