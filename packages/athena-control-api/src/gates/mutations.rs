//! Admission, replay and durable writes shared by HTTP, gRPC and Session tools.
use super::{
    browser_gate_for_run, errors::store_error, gate_create_from_request, gate_request_digest,
    populate_lazy_wake_seed, require_wake_gate_principal, GateRouteState, SessionApiPrincipal,
};
use crate::ApplicationError;
use athena_core_control_service::store::{GateMutationAudit, GateProjectionRow, RetireGateOutcome};
use athena_proto::run::v1 as pb;
use serde_json::json;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

pub(crate) struct GateMutationApplication<'a> {
    pub state: &'a GateRouteState,
    pub principal: &'a SessionApiPrincipal,
    pub run_id: Uuid,
    pub command_id: &'a str,
    pub cancellation: Option<&'a CancellationToken>,
}

impl GateMutationApplication<'_> {
    async fn authorize(&self) -> Result<Uuid, ApplicationError> {
        self.state
            .store
            .authorize_run_gate_action(
                self.run_id,
                self.principal,
                athena_core_control::LabAction::ManageGates,
            )
            .await
            .map_err(store_error)
    }

    fn before_dispatch(&self) -> Result<(), ApplicationError> {
        if let Some(token) = self.cancellation {
            crate::tool_application::require_not_cancelled(token)?;
        }
        Ok(())
    }

    pub(crate) async fn create(
        &self,
        request: pb::GateDefinition,
    ) -> Result<GateProjectionRow, ApplicationError> {
        let user_id = self.authorize().await?;
        let Self {
            state,
            principal,
            run_id,
            command_id,
            ..
        } = *self;
        let mut gate = gate_create_from_request(run_id, user_id, request)?;
        let digest = gate_request_digest(&gate)?;
        if let Some(gate) = state
            .store
            .preflight_create_gate(command_id, &digest, run_id, Some(principal))
            .await
            .map_err(store_error)?
        {
            return Ok(gate);
        }
        let projection = state
            .store
            .get_run_gate_identity(run_id)
            .await
            .map_err(store_error)?;
        require_wake_gate_principal(user_id, projection.principal_user_id, &gate.actions)?;
        if principal.managed_agent_id().is_some()
            && gate.actions.iter().any(|action| {
                matches!(
                    action.wake_agent_mode(),
                    Some(
                        athena_core_control::WakeAgentMode::NewOnce
                            | athena_core_control::WakeAgentMode::NewEach
                    )
                )
            })
        {
            return Err(super::app_error(
                axum::http::StatusCode::FORBIDDEN,
                "Managed Agents cannot create lazy wake targets; use an exact agent_id within your Agent tree",
            ));
        }
        populate_lazy_wake_seed(
            state,
            projection.lab_id,
            run_id,
            user_id,
            projection.launch_session_id,
            &mut gate,
        )
        .await?;
        let gate_name = gate.name.clone();
        self.before_dispatch()?;
        let outcome = state
            .store
            .create_gate_with_digest(
                command_id,
                &digest,
                gate,
                Some(GateMutationAudit {
                    principal: principal.clone(),
                    user_id,
                    action: "gate.create".to_string(),
                    lab_id: projection.lab_id,
                    details: json!({"run_id": run_id.to_string(), "name": gate_name}),
                }),
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        Ok(outcome.gate)
    }

    pub(crate) async fn set_budget(
        &self,
        gate_id: Uuid,
        budget: Option<i64>,
    ) -> Result<GateProjectionRow, ApplicationError> {
        let user_id = self.authorize().await?;
        let Self {
            state,
            principal,
            run_id,
            command_id,
            ..
        } = *self;
        if let Some(gate) = state
            .store
            .preflight_set_gate_budget(command_id, run_id, gate_id, budget, principal)
            .await
            .map_err(store_error)?
        {
            return Ok(gate);
        }
        let projection = state
            .store
            .get_run_gate_identity(run_id)
            .await
            .map_err(store_error)?;
        let gate = browser_gate_for_run(state, run_id, gate_id).await?;
        require_wake_gate_principal(user_id, projection.principal_user_id, &gate.actions)?;
        self.before_dispatch()?;
        let outcome = state
            .store
            .set_gate_budget(
                command_id,
                gate_id,
                budget,
                Some(GateMutationAudit {
                    principal: principal.clone(),
                    user_id,
                    action: "gate.budget.set".to_string(),
                    lab_id: projection.lab_id,
                    details: json!({"run_id": run_id.to_string(), "budget": budget}),
                }),
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        Ok(outcome.gate)
    }

    pub(crate) async fn retire(
        &self,
        gate_id: Uuid,
    ) -> Result<RetireGateOutcome, ApplicationError> {
        let user_id = self.authorize().await?;
        let Self {
            state,
            principal,
            run_id,
            command_id,
            ..
        } = *self;
        if let Some(outcome) = state
            .store
            .preflight_retire_gate(command_id, run_id, gate_id, principal)
            .await
            .map_err(store_error)?
        {
            return Ok(outcome);
        }
        let projection = state
            .store
            .get_run_gate_identity(run_id)
            .await
            .map_err(store_error)?;
        let gate = browser_gate_for_run(state, run_id, gate_id).await?;
        require_wake_gate_principal(user_id, projection.principal_user_id, &gate.actions)?;
        self.before_dispatch()?;
        let outcome = state
            .store
            .retire_gate(
                command_id,
                gate_id,
                Some(GateMutationAudit {
                    principal: principal.clone(),
                    user_id,
                    action: "gate.retire".to_string(),
                    lab_id: projection.lab_id,
                    details: json!({"run_id": run_id.to_string()}),
                }),
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        Ok(outcome)
    }
}
