//! PostgreSQL-backed durable decisions for the typed endpoint stream.
//!
//! The gateway owns transport admission and generation fencing. This module
//! owns replay, durable command acknowledgement, attempt callbacks, and
//! server-authoritative work matching. Endpoint-local journals can therefore
//! reconnect to any API replica without creating a second source of truth.

use crate::endpoint_transport::error_projection::store_status_for as store_status;
mod kubernetes;
use athena_core_control::{AttemptStatus, RuntimeCallbackKind};
use athena_core_control_service::store::compute_endpoints::{
    get_compute_endpoint, list_compute_endpoint_backends,
};
use athena_core_control_service::store::{
    ActionAttemptCapability, ActionAttemptIdentity, ActionAttemptRecoveryMatch,
    ActiveAttemptRestore, AttemptCallbackCommit, AttemptCallbackIdentity, AttemptCallbackOwner,
    AttemptClaimRelease, DispatchedAttemptMatch, PgCoreControlStore, StoreError,
};
#[cfg(test)]
use athena_proto::runtime::endpoint::v1::{command_result, endpoint_command};
use athena_proto::runtime::endpoint::v1::{
    AttemptEvent, AttemptFence, AttemptReconcileAction, AttemptReconcileDisposition,
    CommandAccepted, CommandResult, DurableAckDisposition, ReconcileApplied, ReconcilePlan,
    ReconcileSnapshot, WorkAssignments, WorkClaim,
};
use athena_runtime_plane_service::state::RuntimePlaneState;
use chrono::Utc;
#[cfg(test)]
use prost::Message;
use serde_json::json;
use uuid::Uuid;

use super::attempt_codec::{decode_block_completion, work_assignments};

use super::{EndpointDurableSink, EndpointSessionIdentity};
use crate::compute::ClaimedAttemptAction;
#[cfg(test)]
use recovery_capability::RECOVERY_CAPABILITY_PREFIX;
use recovery_capability::{
    is_recovery_capability, mint_recovery_capability, verify_recovery_capability,
    RecoveryCapabilityClaims,
};

mod recovery_capability;

fn report_event_delivery_diagnostic(
    diagnostic: Option<&athena_proto::runtime::block::v1::EventDeliveryDiagnostic>,
    run_id: Uuid,
    execution_attempt_id: Uuid,
    identity: &EndpointSessionIdentity,
    generation: i64,
) {
    if let Some(diagnostic) = diagnostic.filter(|value| value.unconfirmed_count > 0) {
        tracing::warn!(
            %run_id,
            %execution_attempt_id,
            compute_endpoint_id = %identity.compute_endpoint_id,
            connection_generation = generation,
            unconfirmed_count = diagnostic.unconfirmed_count,
            first_event_id = %diagnostic.first_event_id.chars().take(64).collect::<String>(),
            last_event_id = %diagnostic.last_event_id.chars().take(64).collect::<String>(),
            last_error = %diagnostic.last_error.chars().take(512).collect::<String>(),
            "block worker finished with unconfirmed telemetry delivery"
        );
    }
}

#[derive(Clone)]
pub struct PgEndpointDurableSink {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    data_plane: crate::data_plane::DataPlaneState,
    platform_execution_images: crate::config::PlatformExecutionImages,
    execution_claim_lease_ttl_seconds: i32,
    deployment_limits: std::sync::Arc<dyn crate::edition::DeploymentLimitsProvider>,
}

impl PgEndpointDurableSink {
    pub fn new(
        store: PgCoreControlStore,
        runtime: RuntimePlaneState,
        data_plane: crate::data_plane::DataPlaneState,
        platform_execution_images: crate::config::PlatformExecutionImages,
        execution_claim_lease_ttl_seconds: i32,
        deployment_limits: std::sync::Arc<dyn crate::edition::DeploymentLimitsProvider>,
    ) -> Self {
        Self {
            store,
            runtime,
            data_plane,
            platform_execution_images,
            execution_claim_lease_ttl_seconds: execution_claim_lease_ttl_seconds.max(1),
            deployment_limits,
        }
    }

    fn generation(&self, identity: &EndpointSessionIdentity) -> Result<i64, tonic::Status> {
        i64::try_from(identity.connection_generation)
            .map_err(|_| tonic::Status::failed_precondition("connection generation exceeds i64"))
    }

    async fn release_unprojectable_claims(
        &self,
        identity: &EndpointSessionIdentity,
        actions: &[ClaimedAttemptAction],
        projection_error: &tonic::Status,
    ) {
        let generation = match self.generation(identity) {
            Ok(generation) => generation,
            Err(_) => return,
        };
        for action in actions {
            let execution_attempt_id = action.execution_attempt_id;
            let capability = match ActionAttemptCapability::new(action.dispatch_token.clone()) {
                Ok(capability) => capability,
                Err(error) => {
                    tracing::error!(
                        %error,
                        %execution_attempt_id,
                        "claimed endpoint attempt had no recoverable typed projection identity"
                    );
                    continue;
                }
            };
            let action_identity = ActionAttemptIdentity {
                execution_attempt_id,
                compute_endpoint_id: identity.compute_endpoint_id,
                compute_endpoint_backend_id: action.compute_endpoint_backend_id,

                dispatch_id: action.dispatch_id.clone(),
                capability,
            };
            let request_id = format!(
                "assignment-projection-release:{}:{}",
                execution_attempt_id, action_identity.dispatch_id
            );
            match self
                .store
                .release_endpoint_attempt_claim(
                    &request_id,
                    athena_core_control_service::store::SupervisorFence {
                        compute_endpoint_id: identity.compute_endpoint_id,
                        connection_generation: generation,
                        connection_owner_id: self.runtime.process_id,
                    },
                    execution_attempt_id,
                    AttemptClaimRelease {
                        identity: action_identity,
                        retryable: false,
                        reason: format!(
                            "assignment construction failed: {}",
                            projection_error.message()
                        ),
                        details: Some(json!({
                            "code": format!("{:?}", projection_error.code()),
                            "message": projection_error.message(),
                        })),
                        observed_at: Utc::now(),
                    },
                )
                .await
            {
                Ok(_) => {
                    crate::run_engine::wake_scheduler(&self.runtime);
                }
                Err(error) => {
                    tracing::error!(
                        %error,
                        %execution_attempt_id,
                        "could not release an endpoint claim after typed projection failed"
                    );
                }
            }
        }
    }
}

#[tonic::async_trait]
impl EndpointDurableSink for PgEndpointDurableSink {
    async fn release_supervisor(
        &self,
        identity: &EndpointSessionIdentity,
    ) -> Result<(), tonic::Status> {
        athena_core_control_service::store::kubernetes_dispatches::release_supervisor(
            self.store.pool(),
            self.supervisor(identity)?,
        )
        .await
        .map_err(|error| store_status("release_supervisor", error))
    }

    async fn reconcile(
        &self,
        identity: &EndpointSessionIdentity,
        snapshot: ReconcileSnapshot,
    ) -> Result<ReconcilePlan, tonic::Status> {
        let generation = self.generation(identity)?;
        let recovery_snapshot_id = snapshot.snapshot_id.clone();
        let command_actions = crate::endpoint_command_journal::reconcile_commands(
            self.store.pool(),
            self.runtime.process_id,
            identity,
            snapshot.commands,
        )
        .await?;

        let mut attempt_actions = Vec::with_capacity(snapshot.active_attempts.len());
        for local in snapshot.active_attempts {
            let execution_attempt_id =
                parse_uuid(&local.execution_attempt_id, "execution_attempt_id")?;
            let backend_id = parse_uuid(
                &local.compute_endpoint_backend_id,
                "compute_endpoint_backend_id",
            )?;
            let mut attempt = self.store.get_attempt(execution_attempt_id).await;
            if let Ok(candidate) = &attempt {
                let prior_generation = candidate.claimed_connection_generation;
                let can_adopt = candidate.compute_endpoint_id == Some(identity.compute_endpoint_id)
                    && candidate.compute_endpoint_backend_id == Some(backend_id)
                    && candidate.dispatch_id.as_deref() == Some(local.dispatch_id.as_str())
                    && prior_generation.is_some_and(|prior| prior > 0 && prior < generation)
                    && matches!(
                        candidate.status,
                        AttemptStatus::Dispatched | AttemptStatus::Running | AttemptStatus::Killing
                    );
                if can_adopt {
                    let prior_generation =
                        prior_generation.expect("adoption requires prior generation");
                    let capability = self
                        .store
                        .recover_action_attempt_capability(ActionAttemptRecoveryMatch {
                            execution_attempt_id,
                            compute_endpoint_id: identity.compute_endpoint_id,
                            compute_endpoint_backend_id: backend_id,
                            connection_generation: prior_generation,
                            dispatch_id: local.dispatch_id.clone(),
                            accepted_statuses: vec![
                                AttemptStatus::Dispatched,
                                AttemptStatus::Running,
                                AttemptStatus::Killing,
                            ],
                        })
                        .await
                        .map_err(|error| store_status("recover_attempt_capability", error))?;
                    if let Some(capability) = capability {
                        let request_id = format!(
                            "endpoint-generation-adoption:{}:{}:{}:{}",
                            identity.compute_endpoint_id,
                            generation,
                            recovery_snapshot_id,
                            execution_attempt_id
                        );
                        self.store
                            .restore_active_attempts(
                                &request_id,
                                identity.compute_endpoint_id,
                                self.runtime.process_id,
                                generation,
                                self.execution_claim_lease_ttl_seconds,
                                vec![ActiveAttemptRestore {
                                    execution_attempt_id,
                                    dispatch_id: local.dispatch_id.clone(),
                                    dispatch_token: capability.expose().to_owned(),
                                    expected_connection_generation: prior_generation,
                                }],
                            )
                            .await
                            .map_err(|error| store_status("adopt_attempt_generation", error))?;
                        attempt = self.store.get_attempt(execution_attempt_id).await;
                    }
                }
            }
            let (disposition, reason, attempt_fence) = match attempt {
                Ok(attempt)
                    if attempt.dispatch_id.as_deref() == Some(local.dispatch_id.as_str())
                        && attempt.compute_endpoint_id == Some(identity.compute_endpoint_id)
                        && attempt.compute_endpoint_backend_id == Some(backend_id)
                        && attempt.claimed_connection_generation == Some(generation) =>
                {
                    match attempt.status {
                        AttemptStatus::Dispatched | AttemptStatus::Running => match self
                            .store
                            .recover_action_attempt_capability(ActionAttemptRecoveryMatch {
                                execution_attempt_id,
                                compute_endpoint_id: identity.compute_endpoint_id,
                                compute_endpoint_backend_id: backend_id,
                                connection_generation: generation,
                                dispatch_id: local.dispatch_id.clone(),
                                accepted_statuses: vec![
                                    AttemptStatus::Dispatched,
                                    AttemptStatus::Running,
                                ],
                            })
                            .await
                            .map_err(|error| {
                                store_status("recover_running_attempt_capability", error)
                            })? {
                            Some(capability) => {
                                let claims = RecoveryCapabilityClaims {
                                    execution_attempt_id,
                                    dispatch_id: &local.dispatch_id,
                                    compute_endpoint_id: identity.compute_endpoint_id,
                                    compute_endpoint_backend_id: backend_id,
                                    connection_generation: generation,
                                };
                                (
                                    AttemptReconcileDisposition::Continue,
                                    None,
                                    Some(AttemptFence {
                                        execution_attempt_id: execution_attempt_id.to_string(),
                                        dispatch_id: local.dispatch_id.clone(),
                                        dispatch_token: mint_recovery_capability(
                                            &capability,
                                            claims,
                                        ),
                                        compute_endpoint_backend_id: backend_id.to_string(),
                                    }),
                                )
                            }
                            None => (
                                AttemptReconcileDisposition::Stale,
                                Some("attempt fence changed during reconciliation".to_owned()),
                                None,
                            ),
                        },
                        AttemptStatus::Killing => match self
                            .store
                            .recover_action_attempt_capability(ActionAttemptRecoveryMatch {
                                execution_attempt_id,
                                compute_endpoint_id: identity.compute_endpoint_id,
                                compute_endpoint_backend_id: backend_id,
                                connection_generation: generation,
                                dispatch_id: local.dispatch_id.clone(),
                                accepted_statuses: vec![AttemptStatus::Killing],
                            })
                            .await
                            .map_err(|error| {
                                store_status("recover_cancelling_attempt_capability", error)
                            })? {
                            Some(capability) => {
                                let claims = RecoveryCapabilityClaims {
                                    execution_attempt_id,
                                    dispatch_id: &local.dispatch_id,
                                    compute_endpoint_id: identity.compute_endpoint_id,
                                    compute_endpoint_backend_id: backend_id,
                                    connection_generation: generation,
                                };
                                (
                                    AttemptReconcileDisposition::Cancel,
                                    Some("attempt cancellation is durable".to_owned()),
                                    Some(AttemptFence {
                                        execution_attempt_id: execution_attempt_id.to_string(),
                                        dispatch_id: local.dispatch_id.clone(),
                                        dispatch_token: mint_recovery_capability(
                                            &capability,
                                            claims,
                                        ),
                                        compute_endpoint_backend_id: backend_id.to_string(),
                                    }),
                                )
                            }
                            None => (
                                AttemptReconcileDisposition::Stale,
                                Some("attempt fence changed during reconciliation".to_owned()),
                                None,
                            ),
                        },
                        _ => (
                            AttemptReconcileDisposition::Stale,
                            Some("attempt claim is no longer active".to_owned()),
                            None,
                        ),
                    }
                }
                Ok(_) | Err(StoreError::NotFound { .. }) => (
                    AttemptReconcileDisposition::Stale,
                    Some("attempt fence no longer matches durable state".to_owned()),
                    None,
                ),
                Err(error) => return Err(store_status("get_attempt_for_reconciliation", error)),
            };
            attempt_actions.push(AttemptReconcileAction {
                execution_attempt_id: execution_attempt_id.to_string(),
                dispatch_id: local.dispatch_id,
                disposition: disposition.into(),
                reason,
                attempt_fence,
            });
        }

        // Enrollment fences the prior process but deliberately does not
        // terminalize its work. Only after this Hello snapshot has adopted
        // every locally present attempt may the server mark the remaining
        // old-generation claims as contact-lost.
        let old_generations = sqlx::query_scalar!(
            "SELECT DISTINCT claimed_connection_generation AS \"generation!\" \
             FROM execution_attempts \
             WHERE compute_endpoint_id = $1 \
               AND claimed_connection_generation IS NOT NULL \
               AND claimed_connection_generation < $2 \
               AND status IN ('dispatched', 'running', 'killing') \
             ORDER BY claimed_connection_generation",
            identity.compute_endpoint_id,
            generation,
        )
        .fetch_all(self.store.pool())
        .await
        .map_err(|error| store_status("list_unreported_attempt_generations", error))?;
        let observed_at = Utc::now();
        for old_generation in old_generations {
            let outcome = self
                .store
                .reconcile_connection_generation_attempts(
                    &format!(
                        "endpoint-reconcile-absent:{}:{}:{}",
                        identity.compute_endpoint_id, generation, old_generation
                    ),
                    identity.compute_endpoint_id,
                    old_generation,
                    generation,
                    self.runtime.process_id,
                    "Endpoint attempt was absent from the replacement process recovery snapshot",
                    observed_at,
                    observed_at,
                )
                .await
                .map_err(|error| store_status("release_unreported_attempts", error))?;
            for notification in &outcome.notifications {
                crate::run_notifications::publish_run_notification(
                    &self.runtime,
                    Some(notification),
                );
            }
            if !outcome.affected_run_ids.is_empty() {
                crate::run_engine::wake_scheduler(&self.runtime);
            }
        }

        Ok(ReconcilePlan {
            reconciliation_id: Uuid::new_v4().to_string(),
            snapshot_id: snapshot.snapshot_id,
            attempts: attempt_actions,
            commands: command_actions,
            // Callback request IDs are stable and the store is idempotent, so
            // every locally unacknowledged event is safe and necessary to replay.
            replay_attempt_event_ids: snapshot.unacked_attempt_event_ids,
        })
    }

    async fn reconciliation_applied(
        &self,
        _identity: &EndpointSessionIdentity,
        _applied: ReconcileApplied,
    ) -> Result<(), tonic::Status> {
        // The gateway verifies the reconciliation ID before making this
        // session reachable. No additional durable state is needed.
        Ok(())
    }

    async fn persist_command_accepted(
        &self,
        identity: &EndpointSessionIdentity,
        accepted: CommandAccepted,
    ) -> Result<(), tonic::Status> {
        crate::endpoint_command_journal::persist_command_accepted(
            self.store.pool(),
            self.runtime.process_id,
            identity,
            accepted,
        )
        .await
    }

    async fn persist_command_result(
        &self,
        identity: &EndpointSessionIdentity,
        result: CommandResult,
    ) -> Result<DurableAckDisposition, tonic::Status> {
        crate::endpoint_command_journal::persist_command_result(
            self.store.pool(),
            self.runtime.process_id,
            identity,
            result,
        )
        .await
    }

    #[tracing::instrument(skip_all, fields(
        compute_endpoint_id = %identity.compute_endpoint_id,
        connection_generation = identity.connection_generation,
        event_id = %event.event_id,
        execution_attempt_id = event.attempt.as_ref().map(|fence| fence.execution_attempt_id.as_str()),
        dispatch_id = event.attempt.as_ref().map(|fence| fence.dispatch_id.as_str()),
    ))]
    async fn persist_attempt_event(
        &self,
        identity: &EndpointSessionIdentity,
        event: AttemptEvent,
    ) -> Result<DurableAckDisposition, tonic::Status> {
        let event_id = parse_uuid(&event.event_id, "event_id")?;
        let attempt_fence = event
            .attempt
            .as_ref()
            .ok_or_else(|| tonic::Status::invalid_argument("attempt fence is required"))?;
        let execution_attempt_id =
            parse_uuid(&attempt_fence.execution_attempt_id, "execution_attempt_id")?;
        let compute_endpoint_backend_id = parse_uuid(
            &attempt_fence.compute_endpoint_backend_id,
            "compute_endpoint_backend_id",
        )?;
        let generation = self.generation(identity)?;
        let stale = |reason: &'static str| {
            tracing::info!(
                operation = "persist_attempt_event",
                reason,
                compute_endpoint_id = %identity.compute_endpoint_id,
                connection_generation = generation,
                execution_attempt_id = %execution_attempt_id,
                dispatch_id = %attempt_fence.dispatch_id,
                event_id = %event_id,
                "endpoint attempt event rejected as stale"
            );
            DurableAckDisposition::StaleRejected
        };
        use athena_core_control_service::store::kubernetes_dispatches;
        use athena_proto::runtime::endpoint::v1::attempt_event::Event;
        if let Some(Event::KubernetesResourceCleaned(report)) = &event.event {
            if !kubernetes_dispatches::cleanup_authorized(
                self.store.pool(),
                self.supervisor(identity)?,
                &attempt_fence.dispatch_id,
                report.job_uid.as_deref(),
            )
            .await
            .map_err(|error| store_status("authorize_kubernetes_cleanup_ack", error))?
            {
                return Ok(stale("cleanup_identity_mismatch"));
            }
            self.settle_kubernetes_cancellation(identity, event_id, attempt_fence)
                .await?;
            return Ok(
                if kubernetes_dispatches::confirm_cleanup(
                    self.store.pool(),
                    self.supervisor(identity)?,
                    &attempt_fence.dispatch_id,
                    report.job_uid.as_deref(),
                )
                .await
                .map_err(|error| store_status("confirm_kubernetes_cleanup", error))?
                {
                    DurableAckDisposition::Applied
                } else {
                    stale("cleanup_identity_mismatch")
                },
            );
        }
        let kubernetes_resource = matches!(&event.event, Some(Event::ResourceCreated(report))
            if matches!(report.resource, Some(athena_proto::runtime::endpoint::v1::attempt_resource_created::Resource::Kubernetes(_))));
        if kubernetes_resource {
            let Some(Event::ResourceCreated(report)) = &event.event else {
                unreachable!()
            };
            let handle = super::attempt_codec::decode_resource_identity(report.clone())?;
            match kubernetes_dispatches::record_resource(
                self.store.pool(),
                self.supervisor(identity)?,
                &attempt_fence.dispatch_id,
                &handle,
            )
            .await
            {
                Ok(()) => {}
                // A bounded inventory can race exact cleanup or observe a Job
                // whose old UID is still being retired. Retry on the next scan.
                Err(StoreError::Conflict(_)) => {
                    return Ok(stale("kubernetes_resource_not_current"))
                }
                Err(error) => return Err(store_status("record_kubernetes_resource", error)),
            }
            if attempt_fence.dispatch_token.is_empty() {
                return Ok(DurableAckDisposition::Applied);
            }
        }
        let attempt = match self.store.get_attempt(execution_attempt_id).await {
            Ok(attempt) => attempt,
            Err(StoreError::NotFound { .. }) if kubernetes_resource => {
                return Ok(DurableAckDisposition::Applied)
            }
            Err(StoreError::NotFound { .. }) => return Ok(stale("attempt_missing")),
            Err(error) => return Err(store_status("get_attempt_for_event", error)),
        };
        if attempt.compute_endpoint_id != Some(identity.compute_endpoint_id)
            || attempt.compute_endpoint_backend_id != Some(compute_endpoint_backend_id)
            || attempt.claimed_connection_generation != Some(generation)
            || attempt.dispatch_id.as_deref() != Some(attempt_fence.dispatch_id.as_str())
        {
            if kubernetes_resource {
                return Ok(DurableAckDisposition::Applied);
            }
            return Ok(stale("dispatch_owner_replaced"));
        }
        let delivery_diagnostic = event
            .event
            .as_ref()
            .and_then(|event| event.event_delivery_diagnostic())
            .cloned();
        let claims = RecoveryCapabilityClaims {
            execution_attempt_id,
            dispatch_id: &attempt_fence.dispatch_id,
            compute_endpoint_id: identity.compute_endpoint_id,
            compute_endpoint_backend_id,
            connection_generation: generation,
        };
        let capability = if is_recovery_capability(&attempt_fence.dispatch_token) {
            let Some(capability) = self
                .store
                .recover_action_attempt_capability(ActionAttemptRecoveryMatch {
                    execution_attempt_id,
                    compute_endpoint_id: identity.compute_endpoint_id,
                    compute_endpoint_backend_id,
                    connection_generation: generation,
                    dispatch_id: attempt_fence.dispatch_id.clone(),
                    accepted_statuses: vec![
                        AttemptStatus::Dispatched,
                        AttemptStatus::Running,
                        AttemptStatus::Killing,
                    ],
                })
                .await
                .map_err(|error| store_status("recover_event_capability", error))?
            else {
                return Ok(stale("recovery_dispatch_unavailable"));
            };
            if !verify_recovery_capability(&attempt_fence.dispatch_token, &capability, claims) {
                return Ok(stale("recovery_capability_mismatch"));
            }
            capability
        } else {
            ActionAttemptCapability::new(attempt_fence.dispatch_token.clone())
                .map_err(|error| store_status("decode_dispatch_capability", error))?
        };
        if let Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::ResourceCreated(
            report,
        )) = event.event.as_ref()
        {
            use athena_core_control_service::store::AttemptResourceReportOutcome;
            let handle = super::attempt_codec::decode_resource_identity(report.clone())?;
            let outcome = self
                .store
                .record_attempt_resource(
                    athena_core_control_service::store::SupervisorFence {
                        compute_endpoint_id: identity.compute_endpoint_id,
                        connection_generation: generation,
                        connection_owner_id: self.runtime.process_id,
                    },
                    ActionAttemptIdentity {
                        execution_attempt_id,
                        compute_endpoint_id: identity.compute_endpoint_id,
                        compute_endpoint_backend_id,

                        dispatch_id: attempt_fence.dispatch_id.clone(),
                        capability,
                    },
                    handle,
                )
                .await
                .map_err(|error| store_status("record_attempt_resource", error))?;
            return Ok(match outcome {
                AttemptResourceReportOutcome::Applied => DurableAckDisposition::Applied,
                AttemptResourceReportOutcome::AlreadyApplied => {
                    DurableAckDisposition::AlreadyApplied
                }
                AttemptResourceReportOutcome::Stale => stale("resource_dispatch_replaced"),
            });
        }
        let (kind, completion, failure) = match event.event {
            Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::ResourceCreated(_))
            | Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::KubernetesResourceCleaned(_)) => {
                unreachable!("resource reports are persisted separately from lifecycle callbacks")
            }
            Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::Completed(done)) => (
                RuntimeCallbackKind::BlockComplete,
                Some(decode_block_completion(done.completion.ok_or_else(
                    || tonic::Status::invalid_argument("completed event requires its completion"),
                )?)?),
                None,
            ),
            Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::Failed(failed)) => {
                let failure = failed.failure.ok_or_else(|| {
                    tonic::Status::invalid_argument("AttemptFailed requires Failure")
                })?;
                let failure = crate::application_error::decode_protocol_failure(failure)
                    .map_err(tonic::Status::invalid_argument)?;
                (
                    RuntimeCallbackKind::BlockFailed,
                    None,
                    Some(athena_core_control_service::store::AttemptCallbackFailure {
                        failure,
                        traceback: failed.traceback,
                    }),
                )
            }
            Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::Killed(_)) => {
                (RuntimeCallbackKind::BlockKilled, None, None)
            }
            None => {
                return Err(tonic::Status::invalid_argument(
                    "attempt event variant is required",
                ))
            }
        };
        let accepted_statuses = kind.accepted_statuses();
        let durable_dispatch_token = capability.expose().to_owned();
        let identity_fence = AttemptCallbackIdentity {
            dispatch_id: attempt_fence.dispatch_id.clone(),
            capability: capability.clone(),
            owner: AttemptCallbackOwner::ComputeEndpoint {
                execution_attempt_id,
                run_id: attempt.run_id,
                node_id: attempt.node_id.clone(),
                compute_endpoint_id: identity.compute_endpoint_id,
                compute_endpoint_backend_id,
                connection_generation: generation,
            },
        };
        let inspection = self
            .store
            .inspect_dispatched_attempt_callback(
                execution_attempt_id,
                DispatchedAttemptMatch {
                    run_id: attempt.run_id,
                    node_id: attempt.node_id.clone(),
                    dispatch_id: attempt_fence.dispatch_id.clone(),
                    dispatch_token: durable_dispatch_token,
                    compute_endpoint_id: Some(identity.compute_endpoint_id),
                    connection_generation: generation,
                    accepted_statuses,
                },
            )
            .await
            .map_err(|error| store_status("inspect_attempt_callback", error))?;
        if !inspection.identity_matched {
            return Ok(stale("dispatch_capability_mismatch"));
        }
        if !inspection.status_accepted {
            // A current dispatch with an unexpected status is not evidence of
            // replacement. Keep its journal event until it can be settled.
            tracing::error!(
                execution_attempt_id = %execution_attempt_id,
                dispatch_id = %attempt_fence.dispatch_id,
                event_id = %event_id,
                callback = kind.wire(),
                "current endpoint attempt rejected its callback status"
            );
            return Err(tonic::Status::failed_precondition(
                "current attempt status does not accept this event",
            ));
        }

        let outcome = match self
            .store
            .commit_endpoint_attempt_callback(
                crate::execution_value_delivery::validate_output_projection,
                &format!("endpoint-attempt-event:{event_id}"),
                self.runtime.process_id,
                AttemptCallbackCommit {
                    identity: identity_fence,
                    kind,
                    completion,
                    failure,
                },
            )
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => return Err(store_status("commit_attempt_callback", error)),
        };
        if outcome.attempt.is_none() {
            return Ok(stale("dispatch_owner_changed_during_commit"));
        }
        if outcome.changed {
            report_event_delivery_diagnostic(
                delivery_diagnostic.as_ref(),
                attempt.run_id,
                execution_attempt_id,
                identity,
                generation,
            );
        }
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.notification.as_ref(),
        );
        if outcome.attempt.is_some() {
            crate::run_engine::wake_scheduler(&self.runtime);
        }
        Ok(if outcome.idempotent_replay {
            DurableAckDisposition::AlreadyApplied
        } else {
            DurableAckDisposition::Applied
        })
    }

    async fn claim_work(
        &self,
        identity: &EndpointSessionIdentity,
        claim: WorkClaim,
    ) -> Result<WorkAssignments, tonic::Status> {
        let generation = self.generation(identity)?;
        let endpoint = get_compute_endpoint(self.store.pool(), identity.compute_endpoint_id)
            .await
            .map_err(|error| store_status("get_endpoint_for_work_claim", error))?;
        if endpoint.connection_generation != Some(generation) {
            return Err(tonic::Status::aborted(
                "work claim connection generation was superseded",
            ));
        }
        let backends =
            list_compute_endpoint_backends(self.store.pool(), &[identity.compute_endpoint_id])
                .await
                .map_err(|error| store_status("list_work_claim_backends", error))?;
        let declarations = super::attempt_codec::claim_declarations(
            identity,
            &backends,
            claim.compute_endpoint_backend_id.as_deref(),
        )?;
        let mut renewed_ids = Vec::with_capacity(claim.lease_renewals.len());
        let mut stale_dispatch_ids = Vec::new();
        for renewal in claim.lease_renewals {
            let attempt_id = parse_uuid(&renewal.execution_attempt_id, "execution_attempt_id")?;
            match self.store.get_attempt(attempt_id).await {
                Ok(attempt)
                    if attempt.compute_endpoint_id == Some(identity.compute_endpoint_id)
                        && attempt.claimed_connection_generation == Some(generation)
                        && attempt.dispatch_id.as_deref() == Some(renewal.dispatch_id.as_str())
                        && matches!(
                            attempt.status,
                            AttemptStatus::Dispatched
                                | AttemptStatus::Running
                                | AttemptStatus::Killing
                        ) =>
                {
                    renewed_ids.push(attempt_id);
                }
                Ok(_) | Err(StoreError::NotFound { .. }) => {
                    stale_dispatch_ids.push(renewal.dispatch_id);
                }
                Err(error) => return Err(store_status("renew_attempt_claim", error)),
            }
        }
        let limits = self
            .deployment_limits
            .team_limits(self.store.pool(), endpoint.team_id)
            .await
            .map_err(|error| store_status("read_team_capacity", error))?;
        let claimed = crate::compute::claim_compute_endpoint_work(
            &self.store,
            &self.runtime,
            &self.data_plane,
            &endpoint,
            declarations,
            renewed_ids,
            Some(claim.available_slots),
            self.execution_claim_lease_ttl_seconds,
            limits.max_concurrent_attempts_per_run,
        )
        .await
        .map_err(super::error_projection::application_status)?;
        let mut projection = work_assignments(
            identity,
            claimed,
            stale_dispatch_ids,
            self.platform_execution_images.kubernetes_materializer(),
        );
        for (action, error) in &projection.rejected {
            tracing::warn!(
                execution_attempt_id = %action.execution_attempt_id,
                code = ?error.code(),
                message = error.message(),
                "released one unprojectable assignment without closing the endpoint stream"
            );
            self.release_unprojectable_claims(identity, std::slice::from_ref(action), error)
                .await;
        }
        self.kubernetes_plans(
            identity,
            claim.kubernetes_after_dispatch_id.as_deref(),
            &mut projection.response,
        )
        .await?;
        Ok(projection.response)
    }
}

fn parse_uuid(value: &str, field: &str) -> Result<Uuid, tonic::Status> {
    Uuid::parse_str(value.trim())
        .map_err(|_| tonic::Status::invalid_argument(format!("{field} must be a UUID")))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod retry_tests;

#[cfg(test)]
use athena_proto::{
    endpoint_command_payload_digest,
    runtime::endpoint::v1::{CommandReconcileDisposition, EndpointCommand, LocalCommandPhase},
};
