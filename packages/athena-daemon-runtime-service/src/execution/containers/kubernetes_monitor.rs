//! Missing observations are not workload failures. Retain ownership and retry until
//! Kubernetes supplies an authoritative state or the existing attempt cancellation fires.
use super::*;
use crate::kubernetes::KubernetesTarget;
use tokio::io::AsyncReadExt;

const STATUS_TIMEOUT: Duration = Duration::from_secs(10);
const STATUS_LIMIT: u64 = 1024 * 1024;
const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

pub(crate) async fn read_status(
    target: &KubernetesTarget,
    program: &Path,
    arguments: &[&str],
    timeout: Duration,
) -> Result<Option<Value>, &'static str> {
    tokio::time::timeout(timeout, async {
        let pinned = target
            .prepare(program)
            .await
            .map_err(|_| "credentials unavailable")?;
        let mut child = pinned
            .command(program)
            .args(arguments)
            .arg("--request-timeout=8s")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .map_err(|_| "status command could not start")?;
        let mut output = Vec::new();
        child
            .stdout
            .take()
            .ok_or("status stdout unavailable")?
            .take(STATUS_LIMIT + 1)
            .read_to_end(&mut output)
            .await
            .map_err(|_| "status could not be read")?;
        if output.len() as u64 > STATUS_LIMIT {
            return Err("status output exceeded limit");
        }
        if !child
            .wait()
            .await
            .map_err(|_| "status command could not be awaited")?
            .success()
        {
            return Err("status request failed");
        }
        if output.iter().all(u8::is_ascii_whitespace) {
            return Ok(None);
        }
        serde_json::from_slice(&output)
            .map(Some)
            .map_err(|_| "invalid status JSON")
    })
    .await
    .map_err(|_| "status request timed out")?
}

struct RetryDelay(Duration);

impl RetryDelay {
    fn new() -> Self {
        Self(MONITOR_INTERVAL)
    }
    fn reset(&mut self) {
        self.0 = MONITOR_INTERVAL;
    }
    async fn wait(&mut self, resource: &ManagedResource, reason: &'static str) {
        tracing::warn!(resource_id = %resource.resource_id, reason, retry_seconds = self.0.as_secs(), "Kubernetes status unavailable; retaining attempt ownership");
        tokio::time::sleep(self.0).await;
        self.0 = (self.0 * 2).min(MAX_RETRY_DELAY);
    }
}

fn failed_pods_failure(
    resource: &ManagedResource,
    pods: &Value,
) -> Option<EndpointApplicationError> {
    let items = pods["items"].as_array()?;
    let mut failure: Option<EndpointApplicationError> = None;
    for pod in items
        .iter()
        .filter(|pod| super::owned_pod(resource, pod) && pod["status"]["phase"] == "Failed")
    {
        let disruption = pod
            .pointer("/status/conditions")
            .and_then(Value::as_array)
            .is_some_and(|conditions| {
                conditions.iter().any(|condition| {
                    condition["type"] == "DisruptionTarget" && condition["status"] == "True"
                })
            });
        let cause = materializer_failure(pod).or_else(|| {
            disruption.then(|| {
                worker_loss(
                    "kubernetes_worker_disrupted",
                    "Kubernetes Job failed after confirmed Pod disruption",
                )
            })
        });
        let Some(cause) = cause else {
            continue;
        };
        // One permanent failure is enough to rule out a system retry.
        if !cause.retryable {
            return Some(cause);
        }
        failure = Some(cause);
    }
    failure
}

pub(super) async fn observe(
    resource: &ManagedResource,
    unschedulable_timeout: Option<Duration>,
    evidence: &mut AttemptDiagnostics,
    secrets: &[String],
) -> Result<(), EndpointApplicationError> {
    observe_with_program(
        resource,
        unschedulable_timeout,
        Path::new("kubectl"),
        evidence,
        secrets,
    )
    .await
}

async fn observe_with_program(
    resource: &ManagedResource,
    unschedulable_timeout: Option<Duration>,
    program: &Path,
    evidence: &mut AttemptDiagnostics,
    secrets: &[String],
) -> Result<(), EndpointApplicationError> {
    let ManagedResourceIdentity::Kubernetes {
        target,
        namespace,
        name,
        ..
    } = &resource.identity
    else {
        unreachable!("only Kubernetes resources enter this monitor");
    };
    let selector = format!("job-name={name},{OWNERSHIP_LABEL}={}", resource.resource_id);
    let deadline = unschedulable_timeout.map(|timeout| tokio::time::Instant::now() + timeout);
    let mut worker_started = false;
    let mut retry = RetryDelay::new();
    loop {
        let job = match read_status(
            target,
            program,
            &[
                "get",
                "job",
                name,
                "-n",
                namespace,
                "-o",
                "json",
                "--ignore-not-found",
            ],
            STATUS_TIMEOUT,
        )
        .await
        {
            Ok(Some(job)) => job,
            Ok(None) => {
                return Err(worker_loss(
                    "kubernetes_resource_missing",
                    format!("Kubernetes Job {namespace}/{name} no longer exists"),
                ))
            }
            Err(reason) => {
                retry.wait(resource, reason).await;
                continue;
            }
        };
        validate_kubernetes_job_identity(resource, &job)?;
        if job
            .pointer("/status/succeeded")
            .and_then(Value::as_u64)
            .unwrap_or(0)
            > 0
        {
            return Ok(());
        }
        let failed = job
            .pointer("/status/failed")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if failed > 0 {
            evidence.record("Job status", &job["status"].to_string(), secrets);
            // The Job failure establishes worker loss. This bounded Pod read can
            // refine the cause, including an explicitly permanent startup failure.
            match read_status(
                target,
                program,
                &[
                    "get", "pods", "-n", namespace, "-l", &selector, "-o", "json",
                ],
                STATUS_TIMEOUT,
            )
            .await
            {
                Ok(Some(pods)) if pods["items"].is_array() => {
                    super::diagnostics::collect_pods(resource, &pods, evidence, secrets);
                    if let Some(failure) = failed_pods_failure(resource, &pods) {
                        return Err(failure);
                    }
                }
                Ok(_) => evidence.unavailable("invalid failed Job Pod list", secrets),
                Err(reason) => evidence.unavailable(reason, secrets),
            }
            return Err(worker_loss(
                "kubernetes_worker_failed",
                format!("Kubernetes Job {namespace}/{name} failed before reporting FinishAttempt"),
            ));
        }
        if !worker_started {
            let pods = match read_status(
                target,
                program,
                &[
                    "get", "pods", "-n", namespace, "-l", &selector, "-o", "json",
                ],
                STATUS_TIMEOUT,
            )
            .await
            {
                Ok(Some(pods)) if pods["items"].is_array() => pods,
                Ok(_) => {
                    retry.wait(resource, "invalid Pod list").await;
                    continue;
                }
                Err(reason) => {
                    retry.wait(resource, reason).await;
                    continue;
                }
            };
            for pod in pods["items"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|pod| super::owned_pod(resource, pod))
            {
                if missing_mounted_configuration(target, program, namespace, pod).await {
                    return Err(worker_configuration_failure(namespace, name));
                }
                for status in pod
                    .pointer("/status/containerStatuses")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if status["name"] != "worker" {
                        continue;
                    }
                    if status
                        .pointer("/state/waiting/reason")
                        .and_then(Value::as_str)
                        == Some("CreateContainerConfigError")
                    {
                        return Err(worker_configuration_failure(namespace, name));
                    }
                    worker_started |= status.pointer("/state/running").is_some()
                        || status.pointer("/state/terminated").is_some();
                }
            }
            let scheduled = kubernetes_has_scheduled_pod(resource, &pods)?;
            // Only a fresh successful observation can establish a scheduling timeout.
            if !scheduled && deadline.is_some_and(|end| tokio::time::Instant::now() >= end) {
                for pod in pods["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|pod| super::owned_pod(resource, pod))
                    .take(3)
                {
                    evidence.record(
                        "Scheduling status",
                        &super::diagnostics::pod_status(pod).to_string(),
                        secrets,
                    );
                }
                return Err(EndpointApplicationError::known_unavailable(
                    "kubernetes_unschedulable_timeout",
                    format!(
                        "Kubernetes Job {namespace}/{name} was not scheduled within {} seconds",
                        unschedulable_timeout
                            .expect("deadline has timeout")
                            .as_secs()
                    ),
                ));
            }
        }
        retry.reset();
        tokio::time::sleep(MONITOR_INTERVAL).await;
    }
}

fn worker_configuration_failure(namespace: &str, name: &str) -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "kubernetes_worker_configuration_invalid",
        format!("Kubernetes could not configure the worker for Job {namespace}/{name}; check its configured Secret and ConfigMap names and keys"),
    )
}

async fn missing_mounted_configuration(
    target: &KubernetesTarget,
    program: &Path,
    namespace: &str,
    pod: &Value,
) -> bool {
    if pod["status"]["phase"] != "Pending"
        || !pod["spec"]["volumes"].as_array().is_some_and(|volumes| {
            volumes
                .iter()
                .any(|volume| volume.get("secret").is_some() || volume.get("configMap").is_some())
        })
    {
        return false;
    }
    let Some(uid) = pod["metadata"]["uid"]
        .as_str()
        .filter(|uid| !uid.is_empty())
    else {
        return false;
    };
    let selector = format!("involvedObject.uid={uid}");
    let Ok(Some(events)) = read_status(
        target,
        program,
        &[
            "get",
            "events",
            "-n",
            namespace,
            "--field-selector",
            &selector,
            "-o",
            "json",
        ],
        STATUS_TIMEOUT,
    )
    .await
    else {
        // API unavailability cannot establish a missing configuration object.
        return false;
    };
    events["items"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|event| {
            if event["involvedObject"]["uid"] != uid || event["reason"] != "FailedMount" {
                return false;
            }
            // Classify the kubelet's missing-object/key evidence without persisting
            // or reporting raw event messages (which may contain configuration).
            let message = event["message"]
                .as_str()
                .unwrap_or_default()
                .to_ascii_lowercase();
            ((message.contains("secret ") || message.contains("configmap "))
                && message.contains("not found"))
                || message.contains("references non-existent secret key")
                || message.contains("references non-existent config key")
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixture {
        directory: tempfile::TempDir,
        program: PathBuf,
        resource: ManagedResource,
    }

    impl Fixture {
        fn new(mode: &str) -> Self {
            let directory = tempfile::tempdir().unwrap();
            let program = directory.path().join("kubectl");
            fs::write(directory.path().join("mode"), mode).unwrap();
            fs::write(&program, r#"#!/usr/bin/env python3
import json, sys, time
from pathlib import Path
root = Path(__file__).parent
if sys.argv[1] == 'config':
    print(json.dumps({'clusters': [{'cluster': {'server': 'https://cluster.example'}}], 'users': [{'user': {}}]}))
    sys.exit(0)
args = sys.argv[3:]
assert '--request-timeout=8s' in args
mode = (root / 'mode').read_text()
count = root / ('calls-' + args[1])
n = int(count.read_text()) + 1 if count.exists() else 1
count.write_text(str(n))
if mode == 'hang': time.sleep(5)
if mode == 'transient' and n == 1: sys.exit(1)
if mode == 'missing': sys.exit(0)
if args[1] == 'events':
    if mode == 'events_unavailable': sys.exit(1)
    print((root / 'events.json').read_text())
elif args[1] == 'pods':
    assert args[2:6] == ['-n', 'ns', '-l', 'job-name=job,dev.athena/resource-id=resource']
    if mode in ['pods_unavailable', 'failed_pods_unavailable']: sys.exit(1)
    if mode == 'pod_recovery' and n == 1: sys.exit(1)
    print((root / 'pods.json').read_text() if (root / 'pods.json').exists() else json.dumps({'items': []}))
else:
    status = {} if mode in ['pods_unavailable', 'pod_recovery'] else {'failed': 1, 'conditions': [{'type': 'Failed', 'status': 'True', 'reason': 'BackoffLimitExceeded', 'message': 'Job retry limit reached'}]}
    if (root / 'job-status.json').exists(): status = json.loads((root / 'job-status.json').read_text())
    print(json.dumps({'kind': 'Job', 'metadata': {'namespace': 'ns', 'name': 'job', 'uid': 'replacement' if mode == 'replacement' else 'uid', 'labels': {'dev.athena/resource-id': 'resource'}}, 'status': status}))
"#).unwrap();
            fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
            let resource = ManagedResource {
                resource_id: "resource".into(),
                owner: crate::journal::ResourceOwner::Attempt {
                    attempt: crate::journal::AttemptResourceOwner {
                        run_id: "run".into(),
                        node_id: "node".into(),
                        attempt_id: "attempt".into(),
                        dispatch_id: "resource".into(),
                        compute_endpoint_backend_id: "backend".into(),
                    },
                },
                execution_generation: 1,
                identity: ManagedResourceIdentity::Kubernetes {
                    target: KubernetesTarget {
                        server: "https://cluster.example".into(),
                        certificate_authority_data: None,
                        tls_server_name: None,
                        insecure_skip_tls_verify: false,
                    },
                    namespace: "ns".into(),
                    name: "job".into(),
                    uid: "uid".into(),
                },
            };
            Self {
                directory,
                program,
                resource,
            }
        }

        fn pods(&self, pods: Value) {
            fs::write(self.directory.path().join("pods.json"), pods.to_string()).unwrap();
        }

        async fn failure(&self) -> EndpointApplicationError {
            let mut evidence = AttemptDiagnostics::default();
            let error =
                observe_with_program(&self.resource, None, &self.program, &mut evidence, &[])
                    .await
                    .unwrap_err();
            evidence.project(error, &[])
        }
    }

    fn pod(status: Value) -> Value {
        json!({
            "metadata": {
                "name": "worker-pod",
                "labels": {OWNERSHIP_LABEL: "resource"},
                "ownerReferences": [{"kind": "Job", "uid": "uid", "controller": true}]
            },
            "status": status
        })
    }

    fn disrupted_pod(reason: &str) -> Value {
        pod(json!({
            "phase": "Failed",
            "conditions": [{"type": "DisruptionTarget", "status": "True", "reason": reason}]
        }))
    }

    fn materializer_pod(failure: EndpointApplicationError) -> Value {
        pod(json!({
            "phase": "Failed",
            "initContainerStatuses": [{
                "name": "materialize-code",
                "state": {"terminated": {
                    "exitCode": 1,
                    "message": crate::failure_projection::materializer_failure_message(failure, &[])
                }}
            }]
        }))
    }

    #[tokio::test]
    async fn materializer_failures_keep_their_classification_through_attempt_reporting() {
        use athena_core_control::{Failure, FailureCertainty};
        for failure in [
            EndpointApplicationError::known_unavailable(
                "code_bundle_download_failed",
                "HTTP connection failed: connection reset token=hidden-value",
            )
            .with_certainty(FailureCertainty::Unknown),
            EndpointApplicationError::known_failed_precondition(
                "code_bundle_download_failed",
                "code bundle download returned HTTP 403",
            ),
            EndpointApplicationError::known_failed_precondition(
                "code_bundle_integrity_failed",
                "code bundle SHA-256 does not match its durable reference",
            ),
            EndpointApplicationError::known_invalid_argument(
                "invalid_assignment",
                "ATHENA_CODE_BUNDLE_SIZE_BYTES is required",
            ),
        ] {
            let fixture = Fixture::new("failed");
            let expected = Failure::from(failure.clone());
            fixture.pods(json!({"items": [materializer_pod(failure)]}));
            let reported = crate::failure_projection::decode_failure(
                crate::failure_projection::attempt_application_failure(fixture.failure().await)
                    .failure
                    .unwrap(),
            )
            .unwrap();
            assert_eq!(reported.code, expected.code);
            assert_eq!(reported.kind, expected.kind);
            assert_eq!(reported.retryable, expected.retryable);
            assert_eq!(reported.certainty, expected.certainty);
            assert!(reported
                .message
                .starts_with(&crate::attempt_diagnostics::safe_text(
                    &expected.message,
                    &[],
                    512
                )));
            assert!(reported.message.contains("BackoffLimitExceeded"));
            assert!(!reported.message.contains("hidden-value"));
        }
    }

    #[test]
    fn materializer_failure_requires_valid_owned_init_container_evidence() {
        let fixture = Fixture::new("failed");
        let valid = materializer_pod(EndpointApplicationError::known_unavailable(
            "code_bundle_download_failed",
            "connection reset",
        ));
        let message = "/status/initContainerStatuses/0/state/terminated/message";
        let record: Value =
            serde_json::from_str(valid.pointer(message).unwrap().as_str().unwrap()).unwrap();
        for malformed in [
            "",
            "{",
            "{}",
            "code_bundle_download_failed: connection reset",
        ] {
            let mut pod = valid.clone();
            *pod.pointer_mut(message).unwrap() = json!(malformed);
            assert!(failed_pods_failure(&fixture.resource, &json!({"items": [pod]})).is_none());
        }
        for (field, value) in [
            ("code", json!("")),
            ("code", json!(" unnormalized")),
            ("message", json!("")),
            ("message", json!("unnormalized ")),
            ("kind", json!("invalid")),
            ("certainty", json!("invalid")),
            ("retryable", json!("true")),
            ("retryable", Value::Null),
        ] {
            let mut record = record.clone();
            record[field] = value;
            let mut pod = valid.clone();
            *pod.pointer_mut(message).unwrap() = json!(record.to_string());
            assert!(
                failed_pods_failure(&fixture.resource, &json!({"items": [pod]})).is_none(),
                "{record}"
            );
        }
        for (pointer, value) in [
            (
                "/metadata/labels/dev.athena~1resource-id",
                json!("other-resource"),
            ),
            ("/metadata/ownerReferences/0/uid", json!("replacement-job")),
            ("/metadata/ownerReferences/0/controller", json!(false)),
            ("/status/phase", json!("Running")),
            ("/status/phase", json!("Succeeded")),
            ("/status/initContainerStatuses/0/name", json!("worker")),
            (
                "/status/initContainerStatuses/0/state/terminated/exitCode",
                json!(0),
            ),
            (
                "/status/initContainerStatuses/0/state/terminated/exitCode",
                Value::Null,
            ),
        ] {
            let mut pod = valid.clone();
            *pod.pointer_mut(pointer).unwrap() = value;
            assert!(
                failed_pods_failure(&fixture.resource, &json!({"items": [pod]})).is_none(),
                "{pointer}"
            );
        }
        let mut workload = valid.clone();
        workload["status"]["containerStatuses"] =
            workload["status"]["initContainerStatuses"].take();
        assert!(failed_pods_failure(&fixture.resource, &json!({"items": [workload]})).is_none());
    }

    #[test]
    fn retryable_and_unclassified_pods_cannot_hide_a_permanent_materializer_failure() {
        let fixture = Fixture::new("failed");
        let permanent = materializer_pod(EndpointApplicationError::known_failed_precondition(
            "code_bundle_integrity_failed",
            "SHA-256 mismatch",
        ));
        let transient = materializer_pod(EndpointApplicationError::known_unavailable(
            "code_bundle_download_failed",
            "connection reset",
        ));
        for other in [
            transient.clone(),
            disrupted_pod("TerminationByKubelet"),
            pod(json!({"phase": "Failed"})),
            pod(json!({"phase": "Unknown"})),
        ] {
            for pods in [json!([other, permanent]), json!([permanent, other])] {
                let failure =
                    failed_pods_failure(&fixture.resource, &json!({"items": pods})).unwrap();
                assert_eq!(failure.code, "code_bundle_integrity_failed");
                assert!(!failure.retryable);
            }
        }
        let failure = failed_pods_failure(
            &fixture.resource,
            &json!({"items": [disrupted_pod("TerminationByKubelet"), transient]}),
        )
        .unwrap();
        assert!(failure.retryable);
        assert_eq!(failure.code, "code_bundle_download_failed");
    }

    #[tokio::test]
    async fn missing_file_sources_require_owned_kubelet_evidence_and_api_errors_remain_unknown() {
        let fixture = Fixture::new("pending");
        let ManagedResourceIdentity::Kubernetes { target, .. } = &fixture.resource.identity else {
            unreachable!()
        };
        let pod = json!({"metadata":{"uid":"pod-uid"},"status":{"phase":"Pending"},"spec":{"volumes":[{"secret":{"secretName":"database"}}]}});
        for message in [
            "MountVolume.SetUp failed: secret \"database\" not found",
            "MountVolume.SetUp failed: configmap \"application\" not found",
            "MountVolume.SetUp failed: references non-existent secret key: password",
            "MountVolume.SetUp failed: references non-existent config key: settings",
        ] {
            for uid in ["other-pod", "pod-uid"] {
                fs::write(fixture.directory.path().join("events.json"), json!({"items":[{"reason":"FailedMount","involvedObject":{"uid":uid},"message":message}]}).to_string()).unwrap();
                assert_eq!(
                    missing_mounted_configuration(target, &fixture.program, "ns", &pod).await,
                    uid == "pod-uid"
                );
            }
        }
        fs::write(fixture.directory.path().join("mode"), "events_unavailable").unwrap();
        assert!(!missing_mounted_configuration(target, &fixture.program, "ns", &pod).await);
    }

    #[tokio::test]
    async fn confirmed_eviction_is_retryable_and_preserves_sanitized_evidence() {
        let fixture = Fixture::new("failed");
        let mut evicted = disrupted_pod("TerminationByKubelet");
        evicted["status"]["reason"] = json!("Evicted");
        evicted["status"]["message"] = json!("The node was low on resource: memory.");
        evicted["status"]["containerStatuses"] = json!([{
            "name": "worker",
            "state": {"terminated": {
                "exitCode": 137,
                "reason": "Error",
                "message": "opaque-workload-credential"
            }}
        }]);
        fixture.pods(json!({"items": [evicted]}));
        let error = fixture.failure().await;
        assert_eq!(error.code, "kubernetes_worker_disrupted");
        assert_eq!(error.kind, athena_core_control::FailureKind::Unavailable);
        assert_eq!(
            error.certainty,
            athena_core_control::FailureCertainty::Unknown
        );
        assert!(error.retryable);
        for expected in [
            "BackoffLimitExceeded",
            "Evicted",
            "TerminationByKubelet",
            "137",
        ] {
            assert!(error.message.contains(expected), "{}", error.message);
        }
        assert!(!error.message.contains("opaque-workload-credential"));
        let reported = crate::failure_projection::attempt_application_failure(error)
            .failure
            .unwrap();
        assert_eq!(reported.code, "kubernetes_worker_disrupted");
        assert!(reported.retryable);
    }

    #[test]
    fn disruption_requires_a_failed_pod_and_true_disruption_condition() {
        let fixture = Fixture::new("failed");
        for reason in [
            "TerminationByKubelet",
            "EvictionByEvictionAPI",
            "PreemptionByScheduler",
            "DeletionByTaintManager",
            "DeletionByPodGC",
        ] {
            assert!(failed_pods_failure(
                &fixture.resource,
                &json!({"items": [disrupted_pod(reason)]})
            )
            .is_some_and(
                |failure| failure.retryable && failure.code == "kubernetes_worker_disrupted"
            ));
        }
        for (pointer, value) in [
            ("/status/phase", json!("Running")),
            ("/status/phase", json!("Pending")),
            ("/status/phase", json!("Unknown")),
            ("/status/phase", json!("Succeeded")),
            ("/status/phase", Value::Null),
            ("/status/conditions/0/status", json!("False")),
            ("/status/conditions/0/status", json!("Unknown")),
            ("/status/conditions/0/status", json!(true)),
            ("/status/conditions/0/type", json!("PodScheduled")),
            ("/status/conditions", Value::Null),
        ] {
            let mut pod = disrupted_pod("TerminationByKubelet");
            *pod.pointer_mut(pointer).unwrap() = value;
            assert!(
                failed_pods_failure(&fixture.resource, &json!({"items": [pod]})).is_none(),
                "{pointer}"
            );
        }
    }

    #[test]
    fn disruption_classification_requires_owned_pod_evidence() {
        let fixture = Fixture::new("failed");
        let disrupted = disrupted_pod("EvictionByEvictionAPI");
        for (pointer, value) in [
            (
                "/metadata/labels/dev.athena~1resource-id",
                json!("other-resource"),
            ),
            ("/metadata/ownerReferences/0/uid", json!("replacement-job")),
            ("/metadata/ownerReferences/0/kind", json!("Pod")),
            ("/metadata/ownerReferences/0/controller", json!(false)),
        ] {
            let mut foreign = disrupted.clone();
            *foreign.pointer_mut(pointer).unwrap() = value;
            assert!(failed_pods_failure(&fixture.resource, &json!({"items": [foreign]})).is_none());
        }
        for pods in [
            json!({"items": []}),
            json!({}),
            json!({"items": [pod(json!({"phase": "Failed"}))]}),
        ] {
            assert!(failed_pods_failure(&fixture.resource, &pods).is_none());
        }
        let mut second = disrupted.clone();
        second["metadata"]["name"] = json!("second-pod");
        assert!(
            failed_pods_failure(&fixture.resource, &json!({"items": [disrupted, second]}))
                .is_some_and(
                    |failure| failure.retryable && failure.code == "kubernetes_worker_disrupted"
                )
        );
    }

    #[tokio::test]
    async fn unreported_worker_termination_is_retryable_without_a_semantic_failure() {
        for status in [
            json!({"phase": "Failed", "containerStatuses": [{"name": "worker", "state": {"terminated": {"exitCode": 1, "reason": "Error"}}}]}),
            json!({"phase": "Failed", "containerStatuses": [{"name": "worker", "state": {"terminated": {"exitCode": 137, "reason": "OOMKilled"}}}]}),
            json!({"phase": "Failed", "initContainerStatuses": [{"name": "materialize-code", "state": {"terminated": {"exitCode": 1, "reason": "Error"}}}]}),
            json!({"phase": "Failed", "reason": "Evicted", "message": "Pod ephemeral local storage usage exceeds the total limit of containers."}),
            json!({"phase": "Failed"}),
        ] {
            let fixture = Fixture::new("failed");
            fixture.pods(json!({"items": [pod(status.clone())]}));
            let error = fixture.failure().await;
            assert_eq!(error.code, "kubernetes_worker_failed", "{status}");
            assert!(error.retryable, "{status}");
            assert_eq!(error.kind, athena_core_control::FailureKind::Unavailable);
            assert_eq!(
                error.certainty,
                athena_core_control::FailureCertainty::Unknown
            );
        }
    }

    #[tokio::test]
    async fn confirmed_job_failure_remains_retryable_without_pod_details() {
        let fixture = Fixture::new("failed_pods_unavailable");
        let error = fixture.failure().await;
        assert_eq!(error.code, "kubernetes_worker_failed");
        assert!(error.retryable);
        assert!(error.message.contains("status request failed"));

        for payload in ["{", "", "{}", "{\"items\":[]}"] {
            let fixture = Fixture::new("failed");
            fs::write(fixture.directory.path().join("pods.json"), payload).unwrap();
            let error = fixture.failure().await;
            assert_eq!(error.code, "kubernetes_worker_failed", "{payload}");
            assert!(error.retryable, "{payload}");
        }
    }

    #[tokio::test]
    async fn successful_job_does_not_read_failure_evidence() {
        let fixture = Fixture::new("failed_pods_unavailable");
        fs::write(
            fixture.directory.path().join("job-status.json"),
            json!({"succeeded": 1}).to_string(),
        )
        .unwrap();
        observe_with_program(
            &fixture.resource,
            None,
            &fixture.program,
            &mut AttemptDiagnostics::default(),
            &[],
        )
        .await
        .unwrap();
        let error = worker_exited_before_completion(&fixture.resource);
        assert!(error.retryable);
        assert_eq!(
            error.certainty,
            athena_core_control::FailureCertainty::Unknown
        );
        assert!(!fixture.directory.path().join("calls-pods").exists());
    }

    #[tokio::test]
    async fn missing_native_secret_fails_explicitly_without_a_scheduling_deadline() {
        let fixture = Fixture::new("failed");
        fs::write(fixture.directory.path().join("job-status.json"), "{}").unwrap();
        fixture.pods(json!({"items": [pod(json!({
            "phase": "Pending",
            "containerStatuses": [{"name": "worker", "state": {"waiting": {
                "reason": "CreateContainerConfigError", "message": "secret \"database\" not found"
            }}}]
        }))]}));
        let mut evidence = AttemptDiagnostics::default();
        let error = observe_with_program(
            &fixture.resource,
            None,
            &fixture.program,
            &mut evidence,
            &[],
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "kubernetes_worker_configuration_invalid");
        assert!(!error.retryable);
        assert!(!evidence.project(error, &[]).message.contains("database"));
    }

    #[tokio::test]
    async fn transient_read_failure_waits_for_authoritative_job_result() {
        let mut evidence = AttemptDiagnostics::default();
        let fixture = Fixture::new("transient");
        let error = observe_with_program(
            &fixture.resource,
            None,
            &fixture.program,
            &mut evidence,
            &[],
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "kubernetes_worker_failed");
        assert!(evidence
            .project(error, &[])
            .message
            .contains("BackoffLimitExceeded"));

        assert_eq!(
            fs::read_to_string(fixture.directory.path().join("calls-job")).unwrap(),
            "2"
        );
    }

    #[tokio::test]
    async fn hung_status_command_has_an_outer_deadline() {
        let fixture = Fixture::new("hang");
        let ManagedResourceIdentity::Kubernetes { target, .. } = &fixture.resource.identity else {
            unreachable!()
        };
        let result = read_status(
            target,
            &fixture.program,
            &["get", "job"],
            Duration::from_millis(100),
        )
        .await;
        assert_eq!(result.unwrap_err(), "status request timed out");
    }

    #[tokio::test]
    async fn failed_pod_read_cannot_establish_scheduling_failure() {
        let mut evidence = AttemptDiagnostics::default();
        let fixture = Fixture::new("pods_unavailable");
        let monitor = observe_with_program(
            &fixture.resource,
            Some(Duration::ZERO),
            &fixture.program,
            &mut evidence,
            &[],
        );
        tokio::pin!(monitor);
        // Synchronize on the attempted Pod read rather than assuming subprocess startup speed.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    result = &mut monitor => panic!("unknown observation terminated attempt: {result:?}"),
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {
                        if fixture.directory.path().join("calls-pods").exists() { break; }
                    }
                }
            }
        }).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut monitor)
                .await
                .is_err(),
            "monitor must remain cancellable and retain unknown workload"
        );
    }

    #[tokio::test]
    async fn recovered_pod_read_can_establish_scheduling_failure() {
        let mut evidence = AttemptDiagnostics::default();
        let fixture = Fixture::new("pod_recovery");
        let error = observe_with_program(
            &fixture.resource,
            Some(Duration::ZERO),
            &fixture.program,
            &mut evidence,
            &[],
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "kubernetes_unschedulable_timeout");
        assert_eq!(
            fs::read_to_string(fixture.directory.path().join("calls-pods")).unwrap(),
            "2"
        );
    }

    #[tokio::test]
    async fn confirmed_missing_or_replaced_job_is_not_a_transient_read_failure() {
        for (mode, code) in [
            ("missing", "kubernetes_resource_missing"),
            ("replacement", "kubernetes_resource_replaced"),
        ] {
            let mut evidence = AttemptDiagnostics::default();
            let fixture = Fixture::new(mode);
            let error = observe_with_program(
                &fixture.resource,
                None,
                &fixture.program,
                &mut evidence,
                &[],
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, code);
            assert!(error.retryable);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn observation_retry_backoff_is_capped_and_resettable() {
        let fixture = Fixture::new("missing");
        let mut retry = RetryDelay::new();
        for _ in 0..10 {
            retry.wait(&fixture.resource, "test unavailable").await;
        }
        assert_eq!(retry.0, MAX_RETRY_DELAY);
        retry.reset();
        assert_eq!(retry.0, MONITOR_INTERVAL);
    }
}
