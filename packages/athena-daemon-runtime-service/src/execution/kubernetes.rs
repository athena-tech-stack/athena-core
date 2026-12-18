//! Replaceable supervision. The server alone authorizes Job cleanup.
use super::*;
use athena_proto::runtime::endpoint::v1::{KubernetesDispatchPlan, KubernetesResourceCleaned};

#[cfg(test)]
mod live_tests;

#[derive(Default)]
pub(super) struct InventoryScan {
    last_scan: Option<tokio::time::Instant>,
    continuation: Option<String>,
    reported_dispatches: std::collections::HashSet<String>,
    seen_in_pass: std::collections::HashSet<String>,
}

impl RustEndpointApplication {
    pub(super) async fn reconcile_kubernetes_plans(
        &self,
        plans: Vec<KubernetesDispatchPlan>,
    ) -> ApplicationResult<()> {
        if self.draining.load(Ordering::Acquire) {
            return Ok(());
        }
        for plan in plans {
            let attempt = plan.attempt.as_ref().ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "invalid_kubernetes_dispatch",
                    "dispatch plan omitted its identity",
                )
            })?;
            let dispatch_id = attempt.dispatch_id.clone();
            if plan.cleanup {
                let mut cleanups = self.kubernetes_cleanups.lock().await;
                if cleanups.contains_key(&dispatch_id) {
                    continue;
                }
                let cancellation = CancellationToken::new();
                cleanups.insert(dispatch_id.clone(), cancellation.clone());
                drop(cleanups);
                self.detach_kubernetes_dispatch(&dispatch_id).await;
                let application = self.clone();
                tokio::spawn(async move {
                    let result = tokio::select! {
                        biased;
                        _ = cancellation.cancelled() => Ok(()),
                        result = application.cleanup_kubernetes_dispatch(&plan) => result,
                    };
                    if let Err(error) = result {
                        warn!(%dispatch_id, code = %error.code, "Kubernetes cleanup remains pending");
                    }
                    application
                        .kubernetes_cleanups
                        .lock()
                        .await
                        .remove(&dispatch_id);
                });
                continue;
            }
            let assignment = plan.assignment.as_ref().ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "invalid_kubernetes_dispatch",
                    "live dispatch omitted its assignment",
                )
            })?;
            let (fence, backend) = self.validate_assignment(assignment)?;
            if backend != ExecutionBackend::Kubernetes || &fence != attempt {
                return Err(EndpointApplicationError::known_failed_precondition(
                    "invalid_kubernetes_dispatch",
                    "launch assignment changed dispatch identity",
                ));
            }
            let cancellation = CancellationToken::new();
            {
                let mut active = self.active.lock().await;
                // Already supervised Jobs retain their original launch settings,
                // even when signed URLs or installation configuration change.
                if active.contains_key(&dispatch_id) {
                    continue;
                }
                active.insert(
                    dispatch_id.clone(),
                    ActiveExecution {
                        assignment: assignment.clone(),
                        backend,
                        resource: None,
                        execution_worktree: None,
                        cancellation: cancellation.clone(),
                        finishing: false,
                        terminal_durable: false,
                        teardown_lock: Arc::new(Mutex::new(())),
                    },
                );
                self.rebuild_execution_snapshot(&active);
            }
            let application = self.clone();
            tokio::spawn(async move {
                let result = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return,
                    result = application.supervise_kubernetes(&plan, &cancellation) => result,
                };
                if let Err(failure) = result {
                    if let Err(error) = application
                        .finish_dispatch(
                            &dispatch_id,
                            attempt_event::Event::Failed(attempt_application_failure(failure)),
                        )
                        .await
                    {
                        warn!(%dispatch_id, %error, "Kubernetes failure report remains pending");
                        application.detach_kubernetes_dispatch(&dispatch_id).await;
                    }
                }
            });
        }
        let application = self.clone();
        tokio::spawn(async move {
            application.observe_kubernetes_inventory().await;
        });
        Ok(())
    }

    /// A create already in flight can finish after cancellation observed absence.
    /// Inventory reports reopen durable cleanup; discovery never authorizes deletion.
    async fn observe_kubernetes_inventory(&self) {
        let Ok(mut scan) = self.kubernetes_inventory.try_lock() else {
            return;
        };
        if self.draining.load(Ordering::Acquire)
            || (scan.continuation.is_none()
                && scan
                    .last_scan
                    .is_some_and(|time| time.elapsed() < Duration::from_secs(30)))
        {
            return;
        }
        let Ok(target) = self.supervisor.require_kubernetes_target() else {
            return;
        };
        let Some((backend_id, _)) = self
            .config
            .backends
            .iter()
            .find(|(_, backend)| backend.backend == ExecutionBackend::Kubernetes)
        else {
            return;
        };
        scan.last_scan = Some(tokio::time::Instant::now());
        let page = containers::observe_installation_jobs(
            target,
            &self.config.kubernetes_namespace,
            &self.config.compute_endpoint_id,
            scan.continuation.as_deref(),
        )
        .await;
        let starting_fresh_pass = scan.continuation.is_none();
        if starting_fresh_pass {
            scan.seen_in_pass.clear();
        }
        let Some((jobs, continuation)) = page else {
            scan.continuation = None;
            scan.seen_in_pass.clear();
            return;
        };
        let active_dispatches: std::collections::HashSet<String> =
            self.active.lock().await.keys().cloned().collect();
        let cleanup_dispatches: std::collections::HashSet<String> = self
            .kubernetes_cleanups
            .lock()
            .await
            .keys()
            .cloned()
            .collect();
        for job in jobs {
            if self.draining.load(Ordering::Acquire) {
                return;
            }
            scan.seen_in_pass.insert(job.dispatch_id.clone());
            if active_dispatches.contains(&job.dispatch_id)
                || cleanup_dispatches.contains(&job.dispatch_id)
                || scan.reported_dispatches.contains(&job.dispatch_id)
            {
                continue;
            }
            let dispatch_id = job.dispatch_id.clone();
            let event = AttemptEventDraft {
                event_id: Uuid::new_v4().to_string(),
                attempt: AttemptFence {
                    execution_attempt_id: job.attempt_id,
                    compute_endpoint_backend_id: backend_id.clone(),
                    dispatch_id: job.dispatch_id,
                    dispatch_token: String::new(),
                },
                event: attempt_event::Event::ResourceCreated(AttemptResourceCreated {
                    resource: Some(athena_proto::runtime::endpoint::v1::attempt_resource_created::Resource::Kubernetes(job.resource)),
                }),
            };
            if self.send_attempt_event(event).await.is_err() {
                return;
            }
            scan.reported_dispatches.insert(dispatch_id);
        }
        scan.continuation = continuation;
        if scan.continuation.is_none() {
            let seen = std::mem::take(&mut scan.seen_in_pass);
            scan.reported_dispatches.retain(|id| seen.contains(id));
        }
    }

    async fn supervise_kubernetes(
        &self,
        plan: &KubernetesDispatchPlan,
        cancellation: &CancellationToken,
    ) -> ApplicationResult<()> {
        let target = self
            .supervisor
            .require_kubernetes_target()
            .map_err(kubernetes_error)?;
        let assignment = plan.assignment.as_ref().expect("validated live plan");
        let dispatch = &plan.attempt.as_ref().expect("validated plan").dispatch_id;
        let resource = loop {
            if let Some(resource) =
                containers::reconcile_launch(&self.container_config(), target, plan, cancellation)
                    .await?
            {
                break resource;
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        };
        self.set_active_resource(dispatch, resource.clone()).await?;
        // Local journal failure cannot authorize deletion of healthy work.
        // A replacement can rediscover this UID from the deterministic Job.
        loop {
            match self.emit_resource_created(assignment, &resource).await {
                Ok(()) => break,
                Err(error) => {
                    warn!(dispatch_id = %dispatch, code = %error.code, "retrying Kubernetes resource report");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
        let failure = containers::monitor_container(
            &resource,
            None,
            assignment
                .unschedulable_timeout_seconds
                .map(|seconds| Duration::from_secs(u64::from(seconds))),
            &worker_environment::diagnostic_secrets(assignment),
        )
        .await;
        Err(failure)
    }

    async fn cleanup_kubernetes_dispatch(
        &self,
        plan: &KubernetesDispatchPlan,
    ) -> ApplicationResult<()> {
        let target = self
            .supervisor
            .require_kubernetes_target()
            .map_err(kubernetes_error)?;
        match containers::observe_job(&self.container_config(), target, plan).await? {
            containers::JobObservation::Unknown => return Ok(()),
            containers::JobObservation::Absent => {}
            containers::JobObservation::Present(resource) => {
                if plan.job_uid.is_none() {
                    // Commit a discovered UID before deleting. If this report
                    // or acknowledgement is lost, the next pass rediscovers it.
                    let ManagedResourceIdentity::Kubernetes { uid, .. } = resource.identity else {
                        unreachable!()
                    };
                    return self.send_attempt_event(AttemptEventDraft {
                        event_id: Uuid::new_v4().to_string(), attempt: plan.attempt.clone().expect("validated plan"),
                        event: attempt_event::Event::ResourceCreated(AttemptResourceCreated {
                            resource: Some(athena_proto::runtime::endpoint::v1::attempt_resource_created::Resource::Kubernetes(
                                athena_proto::runtime::endpoint::v1::KubernetesResourceIdentity {
                                    cluster: plan.cluster.clone(), namespace: plan.namespace.clone(), name: plan.job_name.clone(), uid,
                                })),
                        }),
                    }).await;
                }
                crate::lifecycle::cleanup_kubernetes(
                    std::path::Path::new("kubectl"),
                    target,
                    &plan.namespace,
                    &plan.job_name,
                    plan.job_uid.as_deref().expect("cleanup UID was committed"),
                    &resource.resource_id,
                )
                .await
                .map_err(kubernetes_error)?;
            }
        }
        self.send_attempt_event(AttemptEventDraft {
            event_id: Uuid::new_v4().to_string(),
            attempt: plan.attempt.clone().expect("validated plan"),
            event: attempt_event::Event::KubernetesResourceCleaned(KubernetesResourceCleaned {
                job_uid: plan.job_uid.clone(),
            }),
        })
        .await
    }

    async fn detach_kubernetes_dispatch(&self, dispatch_id: &str) {
        let mut active = self.active.lock().await;
        if let Some(execution) = active.remove(dispatch_id) {
            execution.cancellation.cancel();
        }
        self.rebuild_execution_snapshot(&active);
    }

    pub(super) async fn detach_kubernetes(&self) {
        let mut active = self.active.lock().await;
        active.retain(|_, execution| {
            if execution.backend == ExecutionBackend::Kubernetes {
                execution.cancellation.cancel();
                false
            } else {
                true
            }
        });
        self.rebuild_execution_snapshot(&active);
        drop(active);
        let mut cleanups = self.kubernetes_cleanups.lock().await;
        for cancellation in cleanups.values() {
            cancellation.cancel();
        }
        cleanups.clear();
    }
}

fn kubernetes_error(error: crate::lifecycle::LifecycleError) -> EndpointApplicationError {
    EndpointApplicationError::known_unavailable(
        "kubernetes_observation_unavailable",
        error.to_string(),
    )
}
