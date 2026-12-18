//! Transport-neutral ownership for public and browser Run mutations.

use athena_core_control::{lifecycle::RunStatus, transition_run_status};
use athena_core_control_service::store::{
    CreatePreparedRunOutcome, DeleteRunOutcome, PgCoreControlStore, PreparedRunCreate,
    RunApiSnapshotRow, RunDeletionSelector, StoreError,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use uuid::Uuid;

use super::{
    application::{validate_idempotency_key, validate_node_ids, RunCaller},
    ApplicationError,
};

// A storage failure during admission or replay lookup cannot establish that
// no Run was committed. Keep explicit domain rejections definite.
pub(crate) fn launch_admission_error(error: StoreError) -> ApplicationError {
    ApplicationError::from_dispatched_store_mutation(error)
}

// Use after admission: a failed start or follow-up response must retain the
// caller's existing launch key, even when the follow-up error itself is known.
pub(crate) fn unresolved_launch_error(error: ApplicationError) -> ApplicationError {
    error.with_certainty(athena_core_control::FailureCertainty::Unknown)
}

pub(crate) fn unresolved_launch_store_error(error: StoreError) -> ApplicationError {
    ApplicationError::outcome_unknown_from_store_error(error)
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum HeldNodeReleaseSource {
    UserInterface,
    Agent,
}

impl HeldNodeReleaseSource {
    fn as_str(self) -> &'static str {
        match self {
            Self::UserInterface => "ui",
            Self::Agent => "agent",
        }
    }
}

/// One application owner for mutations shared by gRPC, the browser BFF, and
/// session tools.
///
/// Transport adapters authenticate and select their audit source label. This
/// owner retains durable human/action authorization through the mutation,
/// delivers cancellation commands, wakes the Run, and returns the canonical
/// snapshot.
#[derive(Clone)]
pub(crate) struct RunMutationApplication {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
}

impl RunMutationApplication {
    pub(crate) fn new(store: PgCoreControlStore, runtime: RuntimePlaneState) -> Self {
        Self { store, runtime }
    }

    /// Persist one completely prepared Run and publish its canonical live
    /// notification. Browser preparation and public gRPC admission may build
    /// different request context, but neither transport owns this mutation.
    pub(crate) async fn create_prepared_run(
        &self,
        request_id: &str,
        run: PreparedRunCreate,
    ) -> Result<CreatePreparedRunOutcome, ApplicationError> {
        let outcome = self
            .store
            .create_prepared_run(request_id, run)
            .await
            .map_err(launch_admission_error)?;
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.notification.as_ref(),
        );
        Ok(outcome)
    }

    pub(crate) async fn kill_run(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        idempotency_key: &str,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        let principal = crate::session_api::principal(caller);
        let outcome = self
            .store
            .request_authorized_run_kill(&principal, idempotency_key, run_id)
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.mutation.notification.as_ref(),
        );
        crate::run_engine::wake_scheduler(&self.runtime);
        Ok(outcome.snapshot)
    }

    pub(crate) async fn transition_run(
        &self,
        user_id: Uuid,
        run_id: Uuid,
        expected_status: RunStatus,
        new_status: RunStatus,
        idempotency_key: &str,
        audit_action: &'static str,
    ) -> Result<bool, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        if expected_status == new_status {
            return Ok(false);
        }
        transition_run_status(expected_status, new_status).map_err(|error| {
            ApplicationError::known_conflict("invalid_run_transition", error.to_string())
        })?;
        let outcome = self
            .store
            .transition_authorized_run_status(
                user_id,
                idempotency_key,
                run_id,
                expected_status,
                new_status,
                audit_action,
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.notification.as_ref(),
        );
        Ok(!outcome.idempotent_replay)
    }

    pub(crate) async fn delete_run(
        &self,
        caller: &RunCaller,
        lab_id: Uuid,
        selector: RunDeletionSelector,
        idempotency_key: &str,
    ) -> Result<DeleteRunOutcome, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        let outcome = self
            .store
            .delete_authorized_run(
                idempotency_key,
                &crate::session_api::principal(caller),
                lab_id,
                selector,
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_notifications::publish_run_notifications(
            &self.runtime,
            outcome.notifications.iter(),
        );
        Ok(outcome)
    }

    pub(crate) async fn fail_run(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        failure: athena_core_control::Failure,
        idempotency_key: &str,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        let (outcome, snapshot) = self
            .store
            .fail_authorized_active_run(
                &crate::session_api::principal(caller),
                idempotency_key,
                run_id,
                failure,
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.notification.as_ref(),
        );
        crate::run_engine::wake_scheduler(&self.runtime);
        Ok(snapshot)
    }

    pub(crate) async fn kill_nodes(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        node_ids: Vec<String>,
        idempotency_key: &str,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        validate_node_ids(&node_ids)?;
        let principal = crate::session_api::principal(caller);
        let snapshot = self
            .store
            .request_authorized_node_kill(&principal, idempotency_key, run_id, node_ids)
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_engine::wake_scheduler(&self.runtime);
        Ok(snapshot)
    }

    pub(crate) async fn pause_run(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        idempotency_key: &str,
        reason: Option<String>,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        let principal = crate::session_api::principal(caller);
        let (outcome, snapshot) = self
            .store
            .pause_authorized_run(&principal, idempotency_key, run_id, reason)
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.notification.as_ref(),
        );
        crate::run_engine::wake_scheduler(&self.runtime);
        Ok(snapshot)
    }

    pub(crate) async fn resume_run(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        idempotency_key: &str,
        decision: athena_core_control_service::store::ReviewDecision<String>,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        let principal = crate::session_api::principal(caller);
        let (outcome, snapshot) = self
            .store
            .resume_authorized_run(&principal, idempotency_key, run_id, decision)
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.notification.as_ref(),
        );
        crate::run_engine::wake_scheduler(&self.runtime);
        Ok(snapshot)
    }

    pub(crate) async fn release_held_nodes(
        &self,
        caller: &RunCaller,
        run_id: Uuid,
        node_ids: Vec<String>,
        idempotency_key: &str,
        human_source: HeldNodeReleaseSource,
        decision: athena_core_control_service::store::ReviewDecision<
            std::collections::BTreeMap<String, String>,
        >,
    ) -> Result<RunApiSnapshotRow, ApplicationError> {
        validate_idempotency_key(idempotency_key)?;
        validate_node_ids(&node_ids)?;
        let (released_by, source) = match caller {
            RunCaller::Human { user_id } => (Some(*user_id), human_source),
            RunCaller::McpRepl(scope) => (Some(scope.user_id), human_source),
            RunCaller::ApiCredential(cred) => (Some(cred.created_by_user_id), human_source),
            RunCaller::Action { .. } | RunCaller::ManagedAgent(_) => {
                (None, HeldNodeReleaseSource::Agent)
            }
        };
        let principal = crate::session_api::principal(caller);
        let outcome = self
            .store
            .release_authorized_held_nodes(
                &principal,
                idempotency_key,
                run_id,
                node_ids,
                released_by,
                source.as_str().to_string(),
                decision,
            )
            .await
            .map_err(ApplicationError::from_dispatched_store_mutation)?;
        crate::run_engine::wake_scheduler(&self.runtime);
        Ok(outcome.snapshot)
    }
}
