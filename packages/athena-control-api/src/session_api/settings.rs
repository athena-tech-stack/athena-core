//! Caller-private Session settings. Browser and tools share admission and effects.
use crate::{run_api::RunCaller, ApplicationError};
use athena_core_control_service::store::StoreError;
use athena_core_control_service::store::{
    compute_pools,
    session_authoring_placement::{
        preflight_public_session_authoring_pool, set_private_session_authoring_pool,
        set_public_session_authoring_pool, SetPublicSessionAuthoringPool, SetSessionAuthoringPool,
    },
    PgCoreControlStore,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use axum::http::StatusCode;
use uuid::Uuid;

impl super::SessionApplication {
    pub(crate) async fn set_authoring_pool_ref(
        &self,
        caller: &RunCaller,
        mut command: super::SetSessionAuthoringPoolCommand,
    ) -> Result<super::SessionResource, ApplicationError> {
        super::application::validate_idempotency_key(&command.idempotency_key)?;
        command.authoring_pool =
            super::session::normalize_authoring_pool_ref(command.authoring_pool)?;
        let request_digest = super::application::canonical_digest(serde_json::json!({
            "session_id": command.session_id,
            "authoring_pool": command.authoring_pool.as_ref().map(|(scope, name)| {
                serde_json::json!({"scope": scope, "name": name})
            }),
            "expected_version": command.expected_version,
        }))?;
        let principal = super::reads::principal(caller);
        let preflight = preflight_public_session_authoring_pool(
            self.store.pool(),
            self.store.authorization(),
            &principal,
            command.session_id,
            &command.idempotency_key,
            &request_digest,
        )
        .await
        .map_err(super::application::application_store_error)?;
        if preflight.idempotent_replay {
            return self
                .project_session_replay(caller, command.session_id, false)
                .await;
        }
        let selected_compute_pool_id = match command.authoring_pool.as_ref() {
            Some((scope, name)) => Some(
                compute_pools::resolve_compute_pool_by_ref(
                    self.store.pool(),
                    preflight.lab_id,
                    scope,
                    name,
                    preflight.principal_user_id,
                )
                .await
                .map_err(super::application::application_store_error)?
                .id,
            ),
            None => None,
        };
        let outcome = set_public_session_authoring_pool(
            self.store.pool(),
            self.store.authorization(),
            SetPublicSessionAuthoringPool {
                principal,
                session_id: command.session_id,
                selected_compute_pool_id,
                expected_version: command.expected_version,
                idempotency_key: command.idempotency_key,
                request_digest,
            },
        )
        .await
        .map_err(session_mutation_store_error)?;
        if outcome.changed && !outcome.idempotent_replay {
            prepare_after_authoring_pool_change(
                &self.store,
                &self.runtime,
                &self.response_waiters,
                outcome.lab_id,
                outcome.session_id,
                outcome.principal_user_id,
            );
        }
        if outcome.idempotent_replay {
            self.project_session_replay(caller, command.session_id, false)
                .await
        } else {
            self.get_session(caller, command.session_id).await
        }
    }

    pub(crate) async fn set_authoring_pool(
        &self,
        user_id: Uuid,
        session_id: Uuid,
        pool_id: Option<Uuid>,
        expected_version: i32,
    ) -> Result<super::SessionResource, ApplicationError> {
        let lab_id = self.session_lab_for_user(user_id, session_id).await?;
        set_authoring_pool_for_user(
            &self.store,
            &self.runtime,
            &self.response_waiters,
            SetSessionAuthoringPool {
                lab_id,
                session_id,
                user_id,
                selected_compute_pool_id: pool_id,
                expected_version,
            },
        )
        .await?;
        self.get_session(&RunCaller::Human { user_id }, session_id)
            .await
    }
}

pub(crate) async fn set_authoring_pool_for_user(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    command: SetSessionAuthoringPool,
) -> Result<(), ApplicationError> {
    let SetSessionAuthoringPool {
        lab_id,
        session_id,
        user_id,
        ..
    } = command;
    let outcome = set_private_session_authoring_pool(store.pool(), store.authorization(), command)
        .await
        .map_err(session_mutation_store_error)?;
    if outcome.changed {
        prepare_after_authoring_pool_change(store, runtime, waiters, lab_id, session_id, user_id);
    }
    Ok(())
}

fn prepare_after_authoring_pool_change(
    store: &PgCoreControlStore,
    runtime: &RuntimePlaneState,
    waiters: &crate::endpoint_transport::EndpointResponseWaiters,
    lab_id: Uuid,
    session_id: Uuid,
    user_id: Uuid,
) {
    crate::session_notifications::publish_user_session_collection_invalidated(
        runtime, user_id, lab_id, session_id,
    );
    let store = store.clone();
    let runtime = runtime.clone();
    let waiters = waiters.clone();
    runtime.clone().spawn_owned(async move {
        if let Err(error) = crate::session_attachments::prepare_session_attachments_for_user(
            &store, &runtime, &waiters, lab_id, session_id, user_id,
        )
        .await
        {
            tracing::warn!(%lab_id, %session_id, %user_id, status = %error.status(),
                "authoring pool changed; attachment preparation remains pending");
        }
    });
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    #[tokio::test]
    async fn authoring_pool_preparation_is_tracked_and_cancelled_before_pool_close() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://localhost/unused")
            .unwrap();
        let store = PgCoreControlStore::new(pool.clone());
        let runtime = RuntimePlaneState::default();
        let waiters = Default::default();
        prepare_after_authoring_pool_change(
            &store,
            &runtime,
            &waiters,
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
        );
        assert_eq!(
            runtime.drain_owned_tasks(std::time::Duration::ZERO).await,
            1
        );
        pool.close().await;
        prepare_after_authoring_pool_change(
            &store,
            &runtime,
            &waiters,
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4(),
        );
        assert_eq!(
            runtime.drain_owned_tasks(std::time::Duration::ZERO).await,
            0
        );
    }
}

pub(crate) fn session_mutation_store_error(error: StoreError) -> ApplicationError {
    let message = error.to_string();
    match error {
        StoreError::NotFound {
            entity: "Session", ..
        } => ApplicationError::known_from_status(StatusCode::NOT_FOUND, "Session not found"),
        StoreError::NotFound { .. } => {
            ApplicationError::known_from_status(StatusCode::NOT_FOUND, message)
        }
        StoreError::Validation(_)
        | StoreError::Conflict(_)
        | StoreError::RunSchedulerLeaseLost
        | StoreError::TranscriptRuntimeClaimLost
        | StoreError::TurnModelSnapshotChanged
        | StoreError::InterruptPending => {
            ApplicationError::known_from_status(StatusCode::CONFLICT, message)
        }
        StoreError::Forbidden(_) | StoreError::LimitExceeded { .. } => {
            ApplicationError::known_from_status(StatusCode::FORBIDDEN, message)
        }
        StoreError::CredentialDecryption | StoreError::Internal(_) | StoreError::Database(_) => {
            ApplicationError::known_from_status(StatusCode::INTERNAL_SERVER_ERROR, message)
        }
    }
}
