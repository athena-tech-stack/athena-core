//! Deterministic create-or-adopt. API failures never establish Job absence.
use super::*;
mod workers;
use crate::kubernetes::KubernetesTarget;
use athena_proto::runtime::endpoint::v1::KubernetesDispatchPlan;

pub(crate) enum JobObservation {
    Unknown,
    Absent,
    Present(ManagedResource),
}

pub(crate) struct DiscoveredJob {
    pub dispatch_id: String,
    pub attempt_id: String,
    pub resource: athena_proto::runtime::endpoint::v1::KubernetesResourceIdentity,
}

/// Read one bounded Kubernetes list page. A failed/expired list is unknown and
/// restarts on the next pass; it cannot authorize cleanup or execution failure.
pub(crate) async fn observe_installation_jobs(
    target: &KubernetesTarget,
    namespace: &str,
    endpoint: &str,
    continuation: Option<&str>,
) -> Option<(Vec<DiscoveredJob>, Option<String>)> {
    let path = {
        let mut query = url::form_urlencoded::Serializer::new(String::new());
        query.append_pair(
            "labelSelector",
            &format!("dev.athena/endpoint-id={endpoint}"),
        );
        query.append_pair("limit", "16");
        if let Some(cursor) = continuation {
            query.append_pair("continue", cursor);
        }
        format!(
            "/apis/batch/v1/namespaces/{namespace}/jobs?{}",
            query.finish()
        )
    };
    let list = super::kubernetes_monitor::read_status(
        target,
        Path::new("kubectl"),
        &["get", "--raw", &path],
        Duration::from_secs(10),
    )
    .await
    .ok()??;
    let mut jobs = Vec::new();
    for job in list["items"].as_array()? {
        let labels = &job["metadata"]["labels"];
        if labels["dev.athena/endpoint-id"] != endpoint {
            continue;
        }
        let Some(dispatch) = labels[OWNERSHIP_LABEL].as_str() else {
            continue;
        };
        let Some(attempt) = labels["dev.athena/execution-attempt-id"].as_str() else {
            continue;
        };
        let Some(uid) = job["metadata"]["uid"]
            .as_str()
            .filter(|uid| !uid.is_empty())
        else {
            continue;
        };
        let name = athena_core_control::kubernetes::dispatch_job_name(dispatch);
        if uuid::Uuid::parse_str(dispatch).is_err()
            || uuid::Uuid::parse_str(attempt).is_err()
            || job["metadata"]["name"] != name
        {
            continue;
        }
        jobs.push(DiscoveredJob {
            dispatch_id: dispatch.into(),
            attempt_id: attempt.into(),
            resource: athena_proto::runtime::endpoint::v1::KubernetesResourceIdentity {
                cluster: target.server.clone(),
                namespace: namespace.into(),
                name,
                uid: uid.into(),
            },
        });
    }
    let cursor = list["metadata"]["continue"]
        .as_str()
        .filter(|cursor| !cursor.is_empty())
        .map(str::to_owned);
    Some((jobs, cursor))
}

pub(crate) async fn observe_job(
    config: &ContainerExecutionConfig,
    target: &KubernetesTarget,
    plan: &KubernetesDispatchPlan,
) -> Result<JobObservation, EndpointApplicationError> {
    let attempt = plan
        .attempt
        .as_ref()
        .ok_or_else(|| invalid("dispatch identity is missing"))?;
    if target.server != plan.cluster
        || config.kubernetes_namespace != plan.namespace
        || plan.job_name != athena_core_control::kubernetes::dispatch_job_name(&attempt.dispatch_id)
    {
        return Err(invalid(
            "dispatch target differs from the enrolled installation",
        ));
    }
    let job = match super::kubernetes_monitor::read_status(
        target,
        Path::new("kubectl"),
        &[
            "get",
            "job",
            &plan.job_name,
            "-n",
            &plan.namespace,
            "-o",
            "json",
            "--ignore-not-found",
        ],
        Duration::from_secs(10),
    )
    .await
    {
        Ok(Some(job)) => job,
        Ok(None) => return Ok(JobObservation::Absent),
        Err(reason) => {
            tracing::warn!(dispatch_id = %attempt.dispatch_id, reason, "Kubernetes observation is unknown; retaining durable intent");
            return Ok(JobObservation::Unknown);
        }
    };
    let uid = job
        .pointer("/metadata/uid")
        .and_then(Value::as_str)
        .filter(|uid| !uid.is_empty())
        .ok_or_else(|| invalid("observed Job has no UID"))?;
    if plan
        .job_uid
        .as_deref()
        .is_some_and(|expected| expected != uid)
    {
        if plan.cleanup {
            return Ok(JobObservation::Absent);
        }
        return Err(EndpointApplicationError::known_unavailable(
            "kubernetes_resource_replaced",
            "the dispatch's Kubernetes Job was replaced",
        ));
    }
    let resource = ManagedResource {
        resource_id: attempt.dispatch_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: plan
                    .assignment
                    .as_ref()
                    .map(|assignment| assignment.run_id.clone())
                    .unwrap_or_default(),
                node_id: plan
                    .assignment
                    .as_ref()
                    .map(|assignment| assignment.node_id.clone())
                    .unwrap_or_default(),
                attempt_id: attempt.execution_attempt_id.clone(),
                dispatch_id: attempt.dispatch_id.clone(),
                compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.clone(),
            },
        },
        execution_generation: config.connection_generation,
        identity: ManagedResourceIdentity::Kubernetes {
            target: target.clone(),
            namespace: plan.namespace.clone(),
            name: plan.job_name.clone(),
            uid: uid.to_owned(),
        },
    };
    validate_kubernetes_job_identity(&resource, &job)?;
    if job["metadata"]["labels"]["dev.athena/endpoint-id"] != config.compute_endpoint_id {
        return Err(invalid("Job belongs to another runner installation"));
    }
    Ok(JobObservation::Present(resource))
}

pub(crate) async fn reconcile_launch(
    config: &ContainerExecutionConfig,
    target: &KubernetesTarget,
    plan: &KubernetesDispatchPlan,
    cancellation: &CancellationToken,
) -> Result<Option<ManagedResource>, EndpointApplicationError> {
    match observe_job(config, target, plan).await? {
        JobObservation::Present(resource) => return Ok(Some(resource)),
        JobObservation::Unknown => return Ok(None),
        JobObservation::Absent if plan.job_uid.is_some() => {
            return Err(EndpointApplicationError::known_unavailable(
                "kubernetes_resource_missing",
                "the dispatch's Kubernetes Job no longer exists",
            ));
        }
        JobObservation::Absent => {}
    }
    if plan.cleanup || cancellation.is_cancelled() {
        return Ok(None);
    }
    let assignment = plan
        .assignment
        .as_ref()
        .ok_or_else(|| invalid("live dispatch omitted its launch assignment"))?;
    let attempt = assignment.attempt.as_ref().expect("validated assignment");
    super::super::validation::require_worker_endpoint(&config.worker_endpoint)?;
    let (launch, materializer) = kubernetes_launch(assignment)?;
    let bundle = assignment
        .code_bundle
        .as_ref()
        .ok_or_else(|| invalid("launch omitted its code bundle"))?;
    let environment = super::super::worker_environment::worker_environment(
        &config.worker_endpoint,
        &config.compute_endpoint_id,
        &config.endpoint_version,
        CONTAINER_WORKSPACE,
        assignment,
    );
    let mut manifest = kubernetes_manifest(
        config,
        assignment,
        launch,
        materializer,
        bundle,
        &attempt.dispatch_id,
        &plan.job_name,
        &environment,
    )?;
    configure_manifest(&mut manifest, plan, &config.compute_endpoint_id)?;
    let pinned = match target.prepare(Path::new("kubectl")).await {
        Ok(pinned) => pinned,
        Err(_) => return Ok(None),
    };
    let command = pinned.arguments(
        Path::new("kubectl"),
        &["create", "-f", "-", "-o", "json", "--request-timeout=10s"],
    );
    // Even a timeout or AlreadyExists can mean the create committed. Re-read
    // the same name on the next pass; never delete or mint a second identity.
    let create = run_launch_output(
        &command,
        None,
        &BTreeMap::new(),
        Some(serde_json::to_vec(&manifest).expect("Job serializes")),
        cancellation,
        &super::super::worker_environment::diagnostic_secrets(assignment),
    )
    .await;
    if let Err(error) = create {
        tracing::warn!(dispatch_id = %attempt.dispatch_id, code = %error.code, reason = %error.message,
            "Kubernetes create was not acknowledged; retaining intent and checking the same Job");
    }
    #[cfg(test)]
    if std::env::var_os("ATHENA_K8S_TEST_CRASH_AFTER_CREATE").is_some() {
        // A separate test process dies in the create -> resource report gap.
        std::process::exit(88);
    }
    match observe_job(config, target, plan).await? {
        JobObservation::Present(resource) => Ok(Some(resource)),
        JobObservation::Unknown | JobObservation::Absent => Ok(None),
    }
}

fn configure_manifest(
    manifest: &mut Value,
    plan: &KubernetesDispatchPlan,
    endpoint: &str,
) -> Result<(), EndpointApplicationError> {
    manifest["metadata"]["labels"]["dev.athena/endpoint-id"] = json!(endpoint);
    manifest["spec"]["template"]["metadata"]["labels"]["dev.athena/endpoint-id"] = json!(endpoint);
    let pod = &mut manifest["spec"]["template"]["spec"];
    let placement = plan
        .placement
        .as_ref()
        .ok_or_else(|| invalid("dispatch omitted its placement"))?;
    pod["nodeSelector"] = json!(placement.node_selector);
    pod["tolerations"] = json!(placement.tolerations.iter().map(|value| {
        let mut result = json!({"key": value.key, "operator": value.operator, "value": value.value, "effect": value.effect});
        if let Some(seconds) = value.toleration_seconds { result["tolerationSeconds"] = json!(seconds); }
        result
    }).collect::<Vec<_>>());
    let worker = &mut pod["containers"][0];
    let assignment = plan.assignment.as_ref().expect("live plan");
    let allocation = assignment
        .resource_allocation
        .as_ref()
        .expect("validated allocation");
    if allocation.gpu_count > 0 {
        let resource = placement
            .resource_name
            .as_ref()
            .ok_or_else(|| invalid("GPU dispatch omitted its extended resource name"))?;
        for kind in ["requests", "limits"] {
            let resources = worker["resources"][kind]
                .as_object_mut()
                .expect("constructed resources");
            resources.remove("nvidia.com/gpu");
            resources.insert(resource.clone(), json!(allocation.gpu_count.to_string()));
        }
    }
    workers::configure(pod, plan)?;
    Ok(())
}

fn invalid(message: &str) -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition("invalid_kubernetes_dispatch", message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::runtime::endpoint::v1::{
        KubernetesBlockSecret, KubernetesPlacement, KubernetesToleration,
        KubernetesWorkerConfiguration,
    };

    #[test]
    fn dispatch_snapshot_controls_gpu_placement_and_native_secret_delivery() {
        let mut manifest = json!({"metadata":{"labels":{}}, "spec":{"template":{"metadata":{"labels":{}},"spec":{
            "containers":[{"env":[],"resources":{"requests":{"nvidia.com/gpu":"2"},"limits":{"nvidia.com/gpu":"2"}}}]
        }}}});
        let plan = KubernetesDispatchPlan {
            assignment: Some(AttemptAssignment {
                secret_names: vec!["DB_PASSWORD".into()],
                resource_allocation: Some(ResourceAllocation {
                    gpu_count: 2,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            placement: Some(KubernetesPlacement {
                resource_name: Some("custom.example/gpu".into()),
                node_selector: [("accelerator".into(), "l4".into())].into(),
                tolerations: vec![KubernetesToleration {
                    key: "gpu".into(),
                    operator: "Exists".into(),
                    effect: "NoSchedule".into(),
                    ..Default::default()
                }],
            }),
            workers: Some(KubernetesWorkerConfiguration {
                block_secrets: vec![KubernetesBlockSecret {
                    logical_name: "DB_PASSWORD".into(),
                    secret_name: "database".into(),
                    secret_key: "password".into(),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        configure_manifest(&mut manifest, &plan, "installation").unwrap();
        let pod = &manifest["spec"]["template"]["spec"];
        assert_eq!(pod["nodeSelector"]["accelerator"], "l4");
        assert_eq!(pod["tolerations"][0]["operator"], "Exists");
        for kind in ["requests", "limits"] {
            assert!(pod["containers"][0]["resources"][kind]
                .get("nvidia.com/gpu")
                .is_none());
            assert_eq!(
                pod["containers"][0]["resources"][kind]["custom.example/gpu"],
                "2"
            );
        }
        let environment = &pod["containers"][0]["env"][0];
        assert!(environment.get("value").is_none());
        assert_eq!(
            environment["name"],
            athena_core_control::kubernetes::block_secret_environment_name("DB_PASSWORD")
        );
        assert_eq!(
            environment["valueFrom"]["secretKeyRef"],
            json!({"name":"database","key":"password","optional":false})
        );
        assert_eq!(
            manifest["metadata"]["labels"]["dev.athena/endpoint-id"],
            "installation"
        );
    }
}
