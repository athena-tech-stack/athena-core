//! Kubernetes recovery is projected from durable dispatches, not a Pod journal.
use super::*;
use athena_core_control_service::store::{kubernetes_dispatches, SupervisorFence};
use athena_proto::runtime::endpoint::v1::{
    KubernetesDispatchPlan, KubernetesPlacement, KubernetesToleration,
};

const PAGE_SIZE: i64 = 32;

impl PgEndpointDurableSink {
    pub(super) async fn settle_kubernetes_cancellation(
        &self,
        identity: &EndpointSessionIdentity,
        event_id: Uuid,
        fence: &AttemptFence,
    ) -> Result<(), tonic::Status> {
        let attempt_id = parse_uuid(&fence.execution_attempt_id, "execution_attempt_id")?;
        let attempt = match self.store.get_attempt(attempt_id).await {
            Ok(attempt) => attempt,
            Err(StoreError::NotFound { .. }) => return Ok(()),
            Err(error) => return Err(store_status("read_kubernetes_cancellation", error)),
        };
        if attempt.status != AttemptStatus::Killing
            || attempt.dispatch_id.as_deref() != Some(&fence.dispatch_id)
        {
            return Ok(());
        }
        let backend_id = parse_uuid(
            &fence.compute_endpoint_backend_id,
            "compute_endpoint_backend_id",
        )?;
        let generation = self.generation(identity)?;
        let Some(capability) = self
            .store
            .recover_action_attempt_capability(ActionAttemptRecoveryMatch {
                execution_attempt_id: attempt_id,
                compute_endpoint_id: identity.compute_endpoint_id,
                compute_endpoint_backend_id: backend_id,
                connection_generation: generation,
                dispatch_id: fence.dispatch_id.clone(),
                accepted_statuses: vec![AttemptStatus::Killing],
            })
            .await
            .map_err(|error| store_status("read_kubernetes_cancellation_authority", error))?
        else {
            return Ok(());
        };
        let outcome = self
            .store
            .commit_endpoint_attempt_callback(
                crate::execution_value_delivery::validate_output_projection,
                &format!("kubernetes-cleanup-cancellation:{event_id}"),
                self.runtime.process_id,
                AttemptCallbackCommit {
                    identity: AttemptCallbackIdentity {
                        dispatch_id: fence.dispatch_id.clone(),
                        capability,
                        owner: AttemptCallbackOwner::ComputeEndpoint {
                            execution_attempt_id: attempt_id,
                            run_id: attempt.run_id,
                            node_id: attempt.node_id,
                            compute_endpoint_id: identity.compute_endpoint_id,
                            compute_endpoint_backend_id: backend_id,
                            connection_generation: generation,
                        },
                    },
                    kind: RuntimeCallbackKind::BlockKilled,
                    completion: None,
                    failure: None,
                },
            )
            .await
            .map_err(|error| store_status("settle_kubernetes_cancellation", error))?;
        if outcome.changed {
            crate::run_engine::wake_scheduler(&self.runtime);
        }
        crate::run_notifications::publish_run_notification(
            &self.runtime,
            outcome.notification.as_ref(),
        );
        Ok(())
    }

    pub(super) fn supervisor(
        &self,
        identity: &EndpointSessionIdentity,
    ) -> Result<SupervisorFence, tonic::Status> {
        Ok(SupervisorFence {
            compute_endpoint_id: identity.compute_endpoint_id,
            connection_generation: self.generation(identity)?,
            connection_owner_id: self.runtime.process_id,
        })
    }

    pub(super) async fn kubernetes_plans(
        &self,
        identity: &EndpointSessionIdentity,
        after: Option<&str>,
        response: &mut WorkAssignments,
    ) -> Result<(), tonic::Status> {
        if !identity.backends.iter().any(|backend| {
            backend.backend == athena_core_control::discovery_model::ExecutionBackend::Kubernetes
        }) {
            return Ok(());
        }
        let supervisor = self.supervisor(identity)?;
        // Delivery may crash after claim or after this write. Both converge on
        // the same durable dispatch and deterministic Kubernetes Job name.
        for assignment in &response.assignments {
            if assignment.backend
                == athena_proto::execution::v1::ExecutionBackend::Kubernetes as i32
            {
                kubernetes_dispatches::persist_assignment(
                    self.store.pool(),
                    supervisor,
                    assignment,
                )
                .await
                .map_err(|error| store_status("persist_kubernetes_assignment", error))?;
            }
        }
        response.assignments.retain(|assignment| {
            assignment.backend != athena_proto::execution::v1::ExecutionBackend::Kubernetes as i32
        });
        let rows =
            kubernetes_dispatches::reconcile_page(self.store.pool(), supervisor, after, PAGE_SIZE)
                .await
                .map_err(|error| store_status("reconcile_kubernetes_dispatches", error))?;
        response.kubernetes_next_dispatch_id = (rows.len() == PAGE_SIZE as usize)
            .then(|| rows.last().expect("full page").dispatch_id.clone());
        for row in rows {
            let cleanup = row.cleanup_requested_at.is_some();
            let mut assignment = if cleanup { None } else { row.launch_assignment };
            if !cleanup && assignment.is_none() {
                let attempt = self
                    .store
                    .get_attempt(row.execution_attempt_id)
                    .await
                    .map_err(|error| store_status("recover_kubernetes_attempt", error))?;
                // Cancellation/retry can win between the page read and this
                // read. The next pass will deliver its durable cleanup intent.
                if attempt.dispatch_id.as_deref() != Some(&row.dispatch_id)
                    || !matches!(
                        attempt.status,
                        AttemptStatus::Dispatched | AttemptStatus::Running
                    )
                {
                    continue;
                }
                let Some(capability) = self
                    .store
                    .recover_action_attempt_capability(ActionAttemptRecoveryMatch {
                        execution_attempt_id: row.execution_attempt_id,
                        compute_endpoint_id: identity.compute_endpoint_id,
                        compute_endpoint_backend_id: row.compute_endpoint_backend_id,
                        connection_generation: supervisor.connection_generation,
                        dispatch_id: row.dispatch_id.clone(),
                        accepted_statuses: vec![AttemptStatus::Dispatched, AttemptStatus::Running],
                    })
                    .await
                    .map_err(|error| store_status("recover_kubernetes_capability", error))?
                else {
                    continue;
                };
                let bundle =
                    kubernetes_dispatches::launch_bundle(self.store.pool(), &row.dispatch_id)
                        .await
                        .map_err(|error| store_status("recover_kubernetes_bundle", error))?;
                let bundle = match bundle {
                    Some(bundle) => Some(
                        crate::compute::poll::attach_code_bundle_download_url(
                            &self.data_plane,
                            bundle,
                        )
                        .await
                        .map_err(super::super::error_projection::application_status)?,
                    ),
                    None => None,
                };
                let action = crate::compute::poll::recovered_action_payload(
                    &attempt,
                    capability.expose(),
                    bundle,
                )
                .ok_or_else(|| {
                    tonic::Status::failed_precondition(
                        "durable Kubernetes dispatch has no launch projection",
                    )
                })?;
                let recovered = super::super::attempt_codec::assignment_from_action(
                    identity,
                    action,
                    self.platform_execution_images.kubernetes_materializer(),
                )?;
                kubernetes_dispatches::persist_assignment(
                    self.store.pool(),
                    supervisor,
                    &recovered,
                )
                .await
                .map_err(|error| store_status("recover_kubernetes_assignment", error))?;
                assignment = Some(recovered);
            }
            if let Some(bundle) = assignment
                .as_mut()
                .and_then(|assignment| assignment.code_bundle.as_mut())
            {
                let signed = crate::compute::poll::attach_code_bundle_download_url(
                    &self.data_plane,
                    json!({"storage_key": bundle.storage_key}),
                )
                .await
                .map_err(super::super::error_projection::application_status)?;
                bundle.download_url = signed["download_url"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
            }
            let attempt = assignment
                .as_ref()
                .and_then(|assignment| assignment.attempt.clone())
                .unwrap_or_else(|| AttemptFence {
                    execution_attempt_id: row.execution_attempt_id.to_string(),
                    compute_endpoint_backend_id: row.compute_endpoint_backend_id.to_string(),
                    dispatch_id: row.dispatch_id,
                    dispatch_token: String::new(),
                });
            response.kubernetes_dispatches.push(KubernetesDispatchPlan {
                attempt: Some(attempt),
                cluster: row.cluster,
                namespace: row.namespace,
                job_name: row.job_name,
                job_uid: row.job_uid,
                cleanup,
                assignment,
                workers: Some(worker_configuration(row.workers)),
                placement: Some(KubernetesPlacement {
                    resource_name: row.placement.resource_name,
                    node_selector: row.placement.node_selector.into_iter().collect(),
                    tolerations: row
                        .placement
                        .tolerations
                        .into_iter()
                        .map(|value| KubernetesToleration {
                            key: value.key,
                            operator: value.operator,
                            value: value.value,
                            effect: value.effect,
                            toleration_seconds: value.toleration_seconds,
                        })
                        .collect(),
                }),
            });
        }
        // External-orchestrator cancellation (Kubernetes) is represented only
        // by durable dispatch plans, so an old local dispatch can never
        // authorize Job deletion. Runners have exactly one backend, so clearing
        // cancel_dispatch_ids here applies exclusively to external orchestrators.
        if identity.backends.first().is_some_and(|backend| {
            backend.backend.lifecycle_family()
                == athena_core_control::discovery_model::ExecutionLifecycleFamily::ExternalOrchestrator
        }) {
            response.cancel_dispatch_ids.clear();
        }
        Ok(())
    }
}

fn worker_configuration(
    config: athena_core_control::kubernetes::KubernetesWorkerConfiguration,
) -> athena_proto::runtime::endpoint::v1::KubernetesWorkerConfiguration {
    use athena_proto::runtime::endpoint::v1 as pb;
    pb::KubernetesWorkerConfiguration {
        env: config
            .env
            .into_iter()
            .map(|item| pb::KubernetesEnvironmentVariable {
                name: item.name,
                source: item
                    .value
                    .map(pb::kubernetes_environment_variable::Source::Value)
                    .or_else(|| {
                        item.value_from.map(|source| {
                            pb::kubernetes_environment_variable::Source::ConfigMapKeyRef(
                                pb::KubernetesKeyReference {
                                    name: source.config_map_key_ref.name,
                                    key: source.config_map_key_ref.key,
                                },
                            )
                        })
                    }),
            })
            .collect(),
        block_secrets: config
            .block_secrets
            .into_iter()
            .map(|(logical_name, source)| pb::KubernetesBlockSecret {
                logical_name,
                secret_name: source.name,
                secret_key: source.key,
                as_env: source.as_env,
                mount_path: source.mount_path,
            })
            .collect(),
        config_files: config
            .config_files
            .into_iter()
            .map(|file| pb::KubernetesConfigFile {
                config_map_name: file.name,
                config_map_key: file.key,
                mount_path: file.mount_path,
            })
            .collect(),
        service_account_name: config.service_account_name,
        image_pull_secrets: config.image_pull_secrets,
    }
}
