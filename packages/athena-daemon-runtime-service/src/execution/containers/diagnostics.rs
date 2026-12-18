//! Best-effort backend evidence collected before the existing terminal event and teardown.
use super::*;
use crate::attempt_diagnostics::{safe_text, AttemptDiagnostics, LogTail, LOG_LIMIT};
use tokio::io::AsyncReadExt;

const OUTPUT_LIMIT: usize = 64 * 1024;
#[cfg(test)]
const LOG_TAIL_LIMIT: usize = crate::attempt_diagnostics::LOG_LIMIT;
const DEADLINE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy)]
pub(super) enum Capture {
    Structured(usize),
    LogTail,
}

pub(super) async fn read_bounded(
    mut reader: impl tokio::io::AsyncRead + Unpin,
    capture: Capture,
    secrets: &[String],
) -> io::Result<Vec<u8>> {
    let mut result = Vec::new();
    let mut tail = LogTail::default();
    let mut buffer = [0; 4096];
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            return Ok(match capture {
                Capture::Structured(_) => result,
                Capture::LogTail => tail.finish(secrets).into_bytes(),
            });
        }
        match capture {
            Capture::Structured(limit) if result.len() + count > limit => {
                return Err(io::Error::new(
                    io::ErrorKind::FileTooLarge,
                    "structured output exceeded limit",
                ));
            }
            Capture::Structured(_) => result.extend_from_slice(&buffer[..count]),
            Capture::LogTail => tail.push(&buffer[..count], secrets),
        }
    }
}

async fn command(
    arguments: &[String],
    capture: Capture,
    secrets: &[String],
) -> Result<Vec<u8>, String> {
    let mut child = Command::new(arguments.first().ok_or("missing diagnostic command")?)
        .args(&arguments[1..])
        .env_clear()
        .envs(crate::process_environment::host_tool_environment())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| "diagnostic command could not start")?;
    let stdout = child.stdout.take().ok_or("diagnostic stdout unavailable")?;
    let stderr = child.stderr.take().ok_or("diagnostic stderr unavailable")?;
    let (out, err, status) = tokio::try_join!(
        read_bounded(stdout, capture, secrets),
        read_bounded(stderr, Capture::LogTail, secrets),
        child.wait()
    )
    .map_err(|error| {
        if error.kind() == io::ErrorKind::FileTooLarge {
            "structured diagnostic output exceeded limit"
        } else {
            "diagnostic output could not be read"
        }
    })?;
    // Keep a share for each stream: a verbose stderr must not erase the
    // final worker error from stdout. Structured success remains valid JSON.
    let logs = || {
        let stdout = safe_text(&String::from_utf8_lossy(&out), secrets, LOG_LIMIT / 2 - 32);
        let stderr = safe_text(&String::from_utf8_lossy(&err), secrets, LOG_LIMIT / 2 - 32);
        format!("stdout: {stdout}\nstderr: {stderr}")
    };
    if !status.success() {
        return Err(format!("diagnostic command failed ({status}): {}", logs()));
    }
    Ok(match capture {
        Capture::Structured(_) => out,
        Capture::LogTail if out.is_empty() => err,
        Capture::LogTail if err.is_empty() => out,
        Capture::LogTail => logs().into_bytes(),
    })
}

fn append_output(
    evidence: &mut AttemptDiagnostics,
    label: &str,
    output: Result<Vec<u8>, String>,
    secrets: &[String],
) {
    match output {
        Ok(data) => evidence.record(label, &String::from_utf8_lossy(&data), secrets),
        Err(reason) => evidence.unavailable(&format!("{label}: {reason}"), secrets),
    }
}

fn container_statuses(status: &Value) -> impl Iterator<Item = &Value> {
    ["initContainerStatuses", "containerStatuses"]
        .into_iter()
        .filter_map(|field| status[field].as_array())
        .flat_map(|statuses| statuses.iter().take(4))
}

// Container runtime and termination messages can contain injected configuration
// or arbitrary workload output. Retain reasons and state without that text.
pub(super) fn pod_status(pod: &Value) -> Value {
    let mut status = pod["status"].clone();
    for field in ["initContainerStatuses", "containerStatuses"] {
        if let Some(containers) = status.get_mut(field).and_then(Value::as_array_mut) {
            for container in containers {
                for state in ["state", "lastState"] {
                    for phase in ["terminated", "waiting"] {
                        if let Some(detail) = container
                            .get_mut(state)
                            .and_then(|state| state.get_mut(phase))
                            .and_then(Value::as_object_mut)
                        {
                            detail.remove("message");
                        }
                    }
                }
            }
        }
    }
    status
}

async fn collect(
    program: &Path,
    resource: &ManagedResource,
    docker_host: Option<&str>,
    evidence: &mut AttemptDiagnostics,
    secrets: &[String],
) {
    match &resource.identity {
        ManagedResourceIdentity::Docker { container_id, .. } => {
            let Some(host) = docker_host else {
                evidence.unavailable("Docker host missing", secrets);
                return;
            };
            let prefix = vec![
                program.to_string_lossy().into_owned(),
                "--host".into(),
                host.into(),
            ];
            let mut args = prefix;
            args.extend([
                "inspect".into(),
                "--format".into(),
                // Exclude Health.Log and other workload-controlled output.
                "{\"Status\":{{json .State.Status}},\"ExitCode\":{{json .State.ExitCode}},\"OOMKilled\":{{json .State.OOMKilled}},\"Error\":{{json .State.Error}}}".into(),
                container_id.clone(),
            ]);
            append_output(
                evidence,
                "Container state",
                command(&args, Capture::Structured(OUTPUT_LIMIT), secrets).await,
                secrets,
            );
            // Do not collect workload stdout/stderr: task credentials bypass the
            // endpoint, so its assignment-scoped redactor cannot sanitize them.
        }
        ManagedResourceIdentity::Kubernetes {
            target,
            namespace,
            name,
            ..
        } => {
            let Ok(pinned) = target.prepare(program).await else {
                evidence.unavailable("Kubernetes credentials unavailable", secrets);
                return;
            };
            let selector = format!("job-name={name},{OWNERSHIP_LABEL}={}", resource.resource_id);
            let data = match command(
                &pinned.arguments(
                    program,
                    &[
                        "get", "pods", "-n", namespace, "-l", &selector, "-o", "json",
                    ],
                ),
                Capture::Structured(OUTPUT_LIMIT),
                secrets,
            )
            .await
            {
                Ok(data) => data,
                Err(reason) => {
                    evidence.unavailable(&reason, secrets);
                    return;
                }
            };
            let pods = match serde_json::from_slice::<Value>(&data) {
                Ok(pods) => pods,
                Err(_) => {
                    evidence.unavailable("invalid Pod JSON", secrets);
                    return;
                }
            };
            collect_pods(resource, &pods, evidence, secrets);
        }
        _ => {}
    }
}

pub(super) fn resource_description(resource: &ManagedResource) -> String {
    match &resource.identity {
        ManagedResourceIdentity::Docker { container_id, .. } => format!("Docker {container_id}"),
        ManagedResourceIdentity::Kubernetes {
            namespace,
            name,
            uid,
            ..
        } => format!("Kubernetes {namespace}/{name} uid={uid}"),
        ManagedResourceIdentity::Process { pid, .. } => format!("process {pid}"),
    }
}

pub(super) fn collect_pods(
    resource: &ManagedResource,
    pods: &Value,
    evidence: &mut AttemptDiagnostics,
    secrets: &[String],
) {
    let Some(items) = pods["items"].as_array() else {
        evidence.unavailable("Pod list omitted items", secrets);
        return;
    };
    let mut found = false;
    for pod in items.iter().filter(|pod| owned_pod(resource, pod)).take(3) {
        found = true;
        let Some(pod_name) = pod.pointer("/metadata/name").and_then(Value::as_str) else {
            evidence.unavailable("owned Pod omitted name", secrets);
            continue;
        };
        let status = pod_status(pod);
        // Only this platform-owned init process writes a sanitized termination
        // reason. Worker termination messages and arbitrary container logs stay
        // excluded: the endpoint does not possess their credential redaction set.
        if let Some(failure) = materializer_failure(pod) {
            evidence.record(
                &format!("{pod_name}/materialize-code failure"),
                &failure.to_string(),
                secrets,
            );
        }
        // Scheduling and Pod-level failures need not have container statuses.
        for field in ["reason", "message", "conditions"] {
            if let Some(value) = status.get(field) {
                evidence.record(&format!("{pod_name} {field}"), &value.to_string(), secrets);
            }
        }
        for status in container_statuses(&status) {
            let Some(container) = status["name"].as_str() else {
                evidence.unavailable("container status omitted name", secrets);
                continue;
            };
            evidence.record(
                &format!("{pod_name}/{container}"),
                &status["state"].to_string(),
                secrets,
            );
        }
    }
    if !found {
        evidence.unavailable("no owned Pods available", secrets);
    }
}

pub(super) async fn enrich(
    error: EndpointApplicationError,
    resource: &ManagedResource,
    docker_host: Option<&str>,
    secrets: &[String],
    mut evidence: AttemptDiagnostics,
) -> EndpointApplicationError {
    if tokio::time::timeout(
        DEADLINE,
        collect(
            Path::new(match &resource.identity {
                ManagedResourceIdentity::Docker { .. } => "docker",
                _ => "kubectl",
            }),
            resource,
            docker_host,
            &mut evidence,
            secrets,
        ),
    )
    .await
    .is_err()
    {
        evidence.unavailable("Backend diagnostic collection timed out.", secrets);
    }
    evidence.project(error, secrets)
}

#[cfg(test)]
mod tests;
