use crate::ApplicationError;

use athena_core_control_service::store::PgCoreControlStore;
use axum::http::HeaderMap;
use uuid::Uuid;

use crate::auth::{
    authenticate_api_caller, authorize_api_runs_action, AuthenticatedPrincipal, AuthenticatedUser,
};

use super::types::EventRouteState;

pub(super) async fn authenticate(
    state: &EventRouteState,
    headers: &HeaderMap,
) -> Result<AuthenticatedPrincipal, ApplicationError> {
    authenticate_api_caller(state.store.pool(), &state.auth, headers)
        .await
        .map_err(ApplicationError::from)
}

pub(super) async fn verify_runs_access_for_principal(
    store: &PgCoreControlStore,
    run_ids: &[Uuid],
    principal: &AuthenticatedPrincipal,
    action: athena_core_control::LabAction,
) -> Result<Uuid, ApplicationError> {
    let (_, user_id) = authorize_api_runs_action(store, principal, run_ids, action).await?;
    Ok(user_id)
}

pub(super) async fn verify_runs_access(
    store: &PgCoreControlStore,
    run_ids: &[Uuid],
    user_id: Uuid,
    action: athena_core_control::LabAction,
) -> Result<(), ApplicationError> {
    let principal = AuthenticatedPrincipal::HumanUser(AuthenticatedUser { user_id });
    verify_runs_access_for_principal(store, run_ids, &principal, action).await?;
    Ok(())
}
