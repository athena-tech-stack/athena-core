use super::*;

fn with_evidence(
    error: EndpointApplicationError,
    evidence: String,
    secrets: &[String],
) -> EndpointApplicationError {
    let mut diagnostics = AttemptDiagnostics::default();
    if evidence.is_empty() {
        diagnostics.unavailable("Backend diagnostics unavailable.", secrets);
    } else {
        diagnostics.record("Evidence", &evidence, secrets);
    }
    diagnostics.project(error, secrets)
}
const MESSAGE_LIMIT: usize = 8192;
fn failure() -> EndpointApplicationError {
    EndpointApplicationError::known_failed_precondition(
        "kubernetes_worker_failed",
        "Kubernetes Job test failed",
    )
}

#[tokio::test]
async fn captures_startup_stderr_and_persists_it_in_existing_failure() {
    let output = command(
        &[
            "/bin/sh".into(),
            "-c".into(),
            "printf 'The inherited Block worker protocol revision does not match this SDK' >&2"
                .into(),
        ],
        Capture::LogTail,
        &[],
    )
    .await
    .unwrap();
    let error = with_evidence(failure(), String::from_utf8(output).unwrap(), &[]);
    let event = crate::failure_projection::attempt_application_failure(error);
    use athena_proto::runtime::endpoint::v1::{attempt_event, AttemptEvent};
    use prost::Message;
    let event = AttemptEvent {
        event_id: "diagnostic-event".into(),
        event: Some(attempt_event::Event::Failed(event)),
        ..Default::default()
    };
    let directory = tempfile::tempdir().unwrap();
    {
        let journal = crate::journal::EndpointJournal::open(directory.path()).unwrap();
        journal
            .enqueue_event(
                &event.event_id,
                "digest",
                "attempt_failed",
                "attempt",
                event.encode_to_vec(),
            )
            .await
            .unwrap();
    }
    let journal = crate::journal::EndpointJournal::open(directory.path()).unwrap();
    let recovered = journal.recover().await.unwrap();
    let replayed = AttemptEvent::decode(recovered.events[0].event_bytes.as_slice()).unwrap();
    let Some(attempt_event::Event::Failed(failed)) = replayed.event else {
        panic!("expected failure");
    };
    let stored = failed.failure.unwrap();
    assert_eq!(stored.code, "kubernetes_worker_failed");
    assert!(stored
        .message
        .contains("protocol revision does not match this SDK"));
    assert!(!stored.retryable);
}

#[tokio::test]
async fn unavailable_or_oversized_diagnostics_preserve_original_failure() {
    assert!(command(
        &[
            "/bin/sh".into(),
            "-c".into(),
            "echo forbidden >&2; exit 1".into()
        ],
        Capture::LogTail,
        &[]
    )
    .await
    .is_err());
    assert!(read_bounded(
        &vec![b'x'; OUTPUT_LIMIT + 1][..],
        Capture::Structured(OUTPUT_LIMIT),
        &[]
    )
    .await
    .is_err());
    let error = with_evidence(failure(), String::new(), &[]);
    assert_eq!(error.code, "kubernetes_worker_failed");
    assert!(error.message.starts_with("Kubernetes Job test failed"));
    assert!(error.message.contains("diagnostics unavailable"));
}

#[tokio::test]
async fn oversized_logs_keep_final_error_but_json_overflow_is_explicit() {
    let mut data = vec![b'x'; OUTPUT_LIMIT + 100];
    data.extend_from_slice(b"\nfinal startup error");
    let tail = read_bounded(data.as_slice(), Capture::LogTail, &[])
        .await
        .unwrap();
    assert!(tail.len() <= LOG_TAIL_LIMIT);
    assert!(String::from_utf8_lossy(&tail).contains("oversized log record omitted"));
    assert!(tail.ends_with(b"final startup error"));
    let args = vec![
        "/bin/sh".into(),
        "-c".into(),
        "head -c 70000 /dev/zero; printf 'final startup error' >&2".into(),
    ];
    let tail = command(&args, Capture::LogTail, &[]).await.unwrap();
    assert!(tail.ends_with(b"final startup error"));
    let error = command(&args, Capture::Structured(OUTPUT_LIMIT), &[])
        .await
        .unwrap_err();
    assert_eq!(error, "structured diagnostic output exceeded limit");
    let mut evidence = AttemptDiagnostics::default();
    append_output(&mut evidence, "test", Err(error.clone()), &[]);
    assert!(evidence.project(failure(), &[]).message.contains(&error));
}

#[tokio::test]
async fn redacts_credentials_across_read_and_tail_boundaries() {
    let secret = format!("sensitive-{}-ending", "q".repeat(5000));
    let input = format!("{}{}\nfinal error\n", "x".repeat(4090), secret);
    let tail = read_bounded(
        input.as_bytes(),
        Capture::LogTail,
        std::slice::from_ref(&secret),
    )
    .await
    .unwrap();
    let text = String::from_utf8(tail).unwrap();
    assert!(text.contains("[REDACTED]"));
    assert!(!text.contains("qqqq"));
    assert!(!text.contains("-ending"));
    assert!(text.ends_with("final error\n"));
    let input = format!("token={}\nfinal error", "z".repeat(6000));
    let tail = read_bounded(input.as_bytes(), Capture::LogTail, &[])
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8(tail).unwrap(),
        "token=[REDACTED]\nfinal error"
    );
}

#[tokio::test]
async fn multiline_secrets_and_oversized_records_do_not_leak_fragments() {
    let secret = "first-private-line\nsecond-private-line".to_owned();
    let tail = read_bounded(
        secret.as_bytes(),
        Capture::LogTail,
        std::slice::from_ref(&secret),
    )
    .await
    .unwrap();
    assert_eq!(String::from_utf8(tail).unwrap(), "[REDACTED]\n[REDACTED]");
    let input = format!("{}-sensitive-suffix\nnext error", "x".repeat(OUTPUT_LIMIT));
    let tail = read_bounded(input.as_bytes(), Capture::LogTail, &[])
        .await
        .unwrap();
    assert_eq!(
        String::from_utf8(tail).unwrap(),
        "[oversized log record omitted]\nnext error"
    );
}

#[tokio::test]
async fn structured_output_is_not_corrupted_by_cli_stderr() {
    let data = command(
        &[
            "/bin/sh".into(),
            "-c".into(),
            "printf '{}' ; printf warning >&2".into(),
        ],
        Capture::Structured(OUTPUT_LIMIT),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&data).unwrap(), json!({}));
}

#[test]
fn pod_status_excludes_workload_termination_messages() {
    for status in [Value::Null, json!(false), json!("invalid"), json!([])] {
        assert_eq!(pod_status(&json!({"status": status})), status);
    }
    let pod = json!({"status": {
        "containerStatuses": [{"state": {"terminated": {"exitCode": 137, "reason": "OOMKilled", "message": "opaque-task-credential"}},
            "lastState": {"terminated": {"message": "older-task-credential"}}}],
        "initContainerStatuses": [{"state": {"terminated": {"exitCode": 1, "message": "init-output"}}}]
    }});
    let safe = pod_status(&pod).to_string();
    assert!(safe.contains("OOMKilled"));
    assert!(safe.contains("137"));
    for secret in [
        "opaque-task-credential",
        "older-task-credential",
        "init-output",
    ] {
        assert!(!safe.contains(secret));
    }
}

#[tokio::test]
async fn backend_collection_can_be_cancelled_at_deadline() {
    let result = tokio::time::timeout(
        Duration::from_millis(30),
        command(&["/bin/sleep".into(), "5".into()], Capture::LogTail, &[]),
    )
    .await;
    assert!(result.is_err());
}

#[test]
fn redacts_credentials_before_utf8_safe_truncation() {
    let text = format!(
        "opaque-credential Bearer abc.def token=xyz password: hidden {}",
        "é".repeat(MESSAGE_LIMIT)
    );
    let error = with_evidence(failure(), text, &["opaque-credential".into()]);
    for secret in ["opaque-credential", "abc.def", "xyz", "hidden"] {
        assert!(!error.message.contains(secret));
    }
    assert!(error.message.contains("[truncated]"));
    assert!(error.message.len() < MESSAGE_LIMIT + 100);
}
#[test]
fn includes_failed_init_containers_and_workers_but_rejects_foreign_pods() {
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
            target: crate::kubernetes::KubernetesTarget {
                server: "https://cluster.example".into(),
                certificate_authority_data: None,
                tls_server_name: None,
                insecure_skip_tls_verify: false,
            },
            namespace: "ns".into(),
            name: "job".into(),
            uid: "job-uid".into(),
        },
    };
    let mut pod = json!({
        "metadata": {"labels": {OWNERSHIP_LABEL: "resource"},
            "ownerReferences": [{"kind": "Job", "uid": "job-uid", "controller": true}]},
        "status": {
            "initContainerStatuses": [{"name": "materializer", "state": {"terminated": {"exitCode": 1, "reason": "Error"}}}],
            "containerStatuses": [{"name": "worker", "state": {"terminated": {"exitCode": 137, "reason": "OOMKilled"}}}]
        }
    });
    assert!(owned_pod(&resource, &pod));
    let states: Vec<_> = container_statuses(&pod["status"]).collect();
    assert_eq!(states.len(), 2);
    assert_eq!(states[0]["name"], "materializer");
    assert_eq!(states[1]["state"]["terminated"]["reason"], "OOMKilled");
    pod["metadata"]["ownerReferences"][0]["uid"] = json!("replacement");
    assert!(!owned_pod(&resource, &pod));
}
fn fixture(identity: ManagedResourceIdentity) -> ManagedResource {
    ManagedResource {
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
        identity,
    }
}

fn cli(directory: &Path) -> PathBuf {
    let path = directory.join("backend");
    fs::write(&path, r#"#!/usr/bin/env python3
import json, sys
from pathlib import Path
root = Path(__file__).parent
args = sys.argv[1:]
with (root / 'calls').open('a') as f: f.write(' '.join(args) + '\n')
if args[0] == 'config':
    print(json.dumps({'clusters': [{'cluster': {'server': 'https://cluster.example'}}], 'users': [{'user': {}}]}))
    sys.exit(0)
if 'inspect' in args:
    print('{"ExitCode":137,"OOMKilled":true}')
elif 'get' in args:
    print((root / 'pods').read_text())
elif 'logs' in args:
    if '-c' in args and args[args.index('-c') + 1] == 'materializer':
        print('x' * 10000 + '\nmaterializer final error')
    elif (root / 'fail-logs').exists():
        print('forbidden: opaque-credential token=hidden-value', file=sys.stderr)
        sys.exit(1)
    else:
        print('opaque-credential\nworker protocol revision mismatch', file=sys.stderr)
"#).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    path
}

#[tokio::test]
async fn docker_collects_backend_state_without_reading_workload_logs() {
    let dir = tempfile::tempdir().unwrap();
    let program = cli(dir.path());
    fs::write(dir.path().join("fail-logs"), "").unwrap();
    let resource = fixture(ManagedResourceIdentity::Docker {
        docker_host: "unix:///docker.sock".into(),
        container_id: "exact-container".into(),
        ownership_label: "resource".into(),
    });
    // The endpoint does not know credentials delivered directly to the worker.
    let secrets = vec![];
    let mut evidence = AttemptDiagnostics::new(resource_description(&resource), &secrets);
    collect(
        &program,
        &resource,
        Some("unix:///docker.sock"),
        &mut evidence,
        &secrets,
    )
    .await;
    let error = evidence.project(failure(), &secrets);
    for expected in ["exact-container", "OOMKilled", "137"] {
        assert!(error.message.contains(expected), "{}", error.message);
    }
    assert!(!error.message.contains("opaque-credential"));
    assert!(!error.message.contains("hidden-value"));
    assert_eq!(error.code, failure().code);
    assert!(!fs::read_to_string(dir.path().join("calls"))
        .unwrap()
        .contains("logs"));
}

#[tokio::test]
async fn kubernetes_collects_backend_state_without_reading_workload_logs() {
    let dir = tempfile::tempdir().unwrap();
    let program = cli(dir.path());
    let resource = fixture(ManagedResourceIdentity::Kubernetes {
        target: crate::kubernetes::KubernetesTarget {
            server: "https://cluster.example".into(),
            certificate_authority_data: None,
            tls_server_name: None,
            insecure_skip_tls_verify: false,
        },
        namespace: "ns".into(),
        name: "job".into(),
        uid: "uid".into(),
    });
    let materializer_failure = crate::failure_projection::materializer_failure_message(
        EndpointApplicationError::known_unavailable(
            "code_bundle_download_failed",
            "HTTP connection failed token=hidden-value",
        ),
        &[],
    );
    let pod = json!({"metadata": {"name": "owned", "labels": {OWNERSHIP_LABEL: "resource"},
    "ownerReferences": [{"kind": "Job", "uid": "uid", "controller": true}]},
    "status": {"conditions": [{"type": "PodScheduled", "reason": "Unschedulable", "message": "Insufficient gpu"}],
    "initContainerStatuses": [{"name": "materialize-code", "state": {"terminated": {
        "exitCode": 1, "message": materializer_failure
    }}}],
    "containerStatuses": [{"name": "worker", "lastState": {"waiting": {"reason":"CreateContainerConfigError","message":"opaque-injected-configuration"}}, "state": {"terminated": {
        "exitCode": 0, "message": "opaque-worker-credential"
    }}}]}});
    let mut foreign = pod.clone();
    foreign["metadata"]["name"] = json!("foreign");
    foreign["metadata"]["ownerReferences"][0]["uid"] = json!("replacement");
    fs::write(
        dir.path().join("pods"),
        json!({"items": [foreign, pod]}).to_string(),
    )
    .unwrap();
    // The endpoint does not know credentials delivered directly to the worker.
    let secrets = vec![];
    let mut evidence = AttemptDiagnostics::new(resource_description(&resource), &secrets);
    collect(&program, &resource, None, &mut evidence, &secrets).await;
    fs::remove_file(dir.path().join("pods")).unwrap();
    let error = evidence.project(failure(), &secrets);
    for expected in [
        "Insufficient gpu",
        "owned/materialize-code",
        "code_bundle_download_failed: HTTP connection failed",
        "owned/worker",
        "exitCode",
    ] {
        assert!(error.message.contains(expected), "{}", error.message);
    }
    assert!(!error.message.contains("opaque-credential"));
    assert!(!error.message.contains("opaque-worker-credential"));
    assert!(!error.message.contains("opaque-injected-configuration"));
    assert!(!error.message.contains("hidden-value"));
    assert!(!error.message.contains("foreign"));
    assert!(!fs::read_to_string(dir.path().join("calls"))
        .unwrap()
        .contains("logs"));
    // Malformed/unavailable diagnostics do not overwrite the authoritative failure.
    for (payload, expected) in [
        ("{", "invalid Pod JSON"),
        ("{}", "omitted items"),
        ("{\"items\":[]}", "no owned Pods"),
    ] {
        fs::write(dir.path().join("pods"), payload).unwrap();
        let mut evidence = AttemptDiagnostics::default();
        collect(&program, &resource, None, &mut evidence, &secrets).await;
        let error = evidence.project(failure(), &secrets);
        assert_eq!(error.code, "kubernetes_worker_failed");
        assert!(error.message.contains(expected));
    }
}

#[tokio::test]
async fn verbose_stderr_and_cli_failure_do_not_erase_stdout_evidence() {
    for exit in [0, 1] {
        let output = command(&["/bin/sh".into(), "-c".into(), format!("printf 'stdout worker error'; head -c 10000 /dev/zero >&2; printf 'stderr worker error' >&2; exit {exit}")], Capture::LogTail, &[]).await;
        let text = match output {
            Ok(bytes) => String::from_utf8(bytes).unwrap(),
            Err(text) => text,
        };
        assert!(text.contains("stdout worker error"));
        assert!(text.contains("stderr worker error"));
    }
}
