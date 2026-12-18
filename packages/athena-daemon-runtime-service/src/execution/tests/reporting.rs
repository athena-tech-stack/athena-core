use super::*;
use crate::{
    endpoint_runtime::{EndpointRuntime, EndpointRuntimeConfig, EndpointRuntimeError},
    endpoint_transport::{EndpointConnectRequest, EndpointRecoveryState},
};
use athena_proto::{
    runtime::endpoint::v1::{
        endpoint_gateway_service_server::{EndpointGatewayService, EndpointGatewayServiceServer},
        endpoint_session_request, endpoint_session_response, AttemptEvent, AttemptEventAck,
        DurableAckDisposition, EndpointRole, EndpointSessionRequest, EndpointSessionResponse,
        Hello, HelloAck, ReconcileActivated, ReconcilePlan, SessionFence,
    },
    transport::CURRENT_ENDPOINT_PROTOCOL_REVISION,
};
use tokio::{net::TcpListener, sync::mpsc};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::{transport::Server, Request, Response, Status, Streaming};

fn identity() -> AttemptIdentity {
    AttemptIdentity {
        run_id: Uuid::new_v4().to_string(),
        node_id: "train".into(),
        attempt_id: Uuid::new_v4().to_string(),
        dispatch_id: Uuid::new_v4().to_string(),
        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
        execution_generation: 7,
    }
}

async fn insert_unlaunched(application: &RustEndpointApplication, assignment: AttemptAssignment) {
    application.active.lock().await.insert(
        assignment.attempt.as_ref().unwrap().dispatch_id.clone(),
        ActiveExecution {
            assignment,
            backend: ExecutionBackend::Process,
            resource: None,
            execution_worktree: None,
            cancellation: CancellationToken::new(),
            finishing: false,
            terminal_durable: false,
            teardown_lock: Arc::new(Mutex::new(())),
        },
    );
}

async fn report_resource(application: &RustEndpointApplication, assignment: &AttemptAssignment) {
    use athena_proto::runtime::endpoint::v1::{attempt_resource_created, ProcessResourceIdentity};
    application
        .send_attempt_event(AttemptEventDraft {
            event_id: Uuid::new_v4().to_string(),
            attempt: assignment.attempt.clone().unwrap(),
            event: attempt_event::Event::ResourceCreated(AttemptResourceCreated {
                resource: Some(attempt_resource_created::Resource::Process(
                    ProcessResourceIdentity {
                        pid: 123,
                        process_start_id: "test-process-start".into(),
                        process_group_id: 123,
                    },
                )),
            }),
        })
        .await
        .unwrap();
}

fn reject_writes(journal: &EndpointJournal, event_kind: &str) {
    rusqlite::Connection::open(journal.state_dir().join("endpoint-journal.sqlite3"))
        .unwrap()
        .execute_batch(&format!(
            "CREATE TRIGGER reject_attempt_failure BEFORE INSERT ON delivery_outbox
             WHEN NEW.event_kind = '{event_kind}'
             BEGIN SELECT RAISE(FAIL, 'injected attempt persistence failure'); END;",
        ))
        .unwrap();
}

#[tokio::test]
async fn resource_report_keeps_the_backend_job_identity_in_the_durable_outbox() {
    use athena_proto::runtime::endpoint::v1::{
        attempt_resource_created::Resource, KubernetesResourceIdentity,
    };
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let (application, _) = test_application(
        directory.path(),
        journal.clone(),
        ResourceSupervisor::new(journal.clone(), None),
    );
    let identity = identity();
    let assignment = process_assignment(&identity);
    let resource = ManagedResource {
        resource_id: identity.dispatch_id.clone(),
        owner: crate::journal::ResourceOwner::Attempt {
            attempt: crate::journal::AttemptResourceOwner {
                run_id: identity.run_id,
                node_id: identity.node_id,
                attempt_id: identity.attempt_id,
                dispatch_id: identity.dispatch_id,
                compute_endpoint_backend_id: identity.compute_endpoint_backend_id,
            },
        },
        execution_generation: 7,
        identity: ManagedResourceIdentity::Kubernetes {
            target: crate::kubernetes::KubernetesTarget {
                server: "https://cluster.example".into(),
                certificate_authority_data: Some("local-trust-material".into()),
                tls_server_name: None,
                insecure_skip_tls_verify: false,
            },
            namespace: "workers".into(),
            name: "actual-dispatch-job-name".into(),
            uid: "observed-job-uid".into(),
        },
    };
    application
        .emit_resource_created(&assignment, &resource)
        .await
        .unwrap();
    let attempt_event::Event::ResourceCreated(report) =
        persisted_event(&journal, "attempt_resource_created").await
    else {
        panic!("expected a physical resource report")
    };
    assert_eq!(
        report.resource,
        Some(Resource::Kubernetes(KubernetesResourceIdentity {
            cluster: "https://cluster.example".into(),
            namespace: "workers".into(),
            name: "actual-dispatch-job-name".into(),
            uid: "observed-job-uid".into(),
        }))
    );
}

fn assert_persistence_failure(error: EndpointRuntimeError) {
    assert!(
        matches!(error, EndpointRuntimeError::Application(_)),
        "{error:?}"
    );
    assert!(error.to_string().contains("terminal_persistence_failed"));
    assert!(error
        .to_string()
        .contains("injected attempt persistence failure"));
}

fn failed() -> attempt_event::Event {
    attempt_event::Event::Failed(attempt_application_failure(worker_loss(
        "worker_exited",
        "worker exited 7",
    )))
}

fn config(application: &RustEndpointApplication, server: String) -> EndpointRuntimeConfig {
    EndpointRuntimeConfig::with_defaults(
        EndpointConnectRequest {
            gateway_uri: server,
            access_token: "test-token".into(),
            hello: Hello {
                compute_endpoint_id: application.config.compute_endpoint_id.clone(),
                machine_id: "reporting-test-machine".into(),
                connection_generation: 7,
                role: EndpointRole::Sync.into(),
                endpoint_version: "test".into(),
                protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
                ..Default::default()
            },
            recovery: EndpointRecoveryState {
                snapshot_id: Uuid::new_v4().to_string(),
                active_attempts: Vec::new(),
                commands: Vec::new(),
                unacked_attempt_event_ids: Vec::new(),
            },
        },
        Uuid::new_v4(),
        crate::journal::EndpointRole::Sync,
    )
}

#[tokio::test]
async fn journal_failure_survives_coalescing_and_is_fatal_before_reconnect() {
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let (application, notifications) = test_application(
        directory.path(),
        journal.clone(),
        ResourceSupervisor::new(journal.clone(), None),
    );
    let identity = identity();
    let assignment = process_assignment(&identity);
    insert_unlaunched(&application, assignment.clone()).await;
    for _ in 0..64 {
        report_resource(&application, &assignment).await;
    }
    reject_writes(&journal, "attempt_failed");
    let report = tokio::time::timeout(
        Duration::from_secs(1),
        application.finish_dispatch(&identity.dispatch_id, failed()),
    )
    .await
    .expect("reporting must not wait for its reader");
    assert_eq!(report.unwrap_err().code, "terminal_persistence_failed");
    assert!(!application.active.lock().await[&identity.dispatch_id].terminal_durable);
    assert_eq!(
        notifications.borrow().as_ref().unwrap_err().code,
        "terminal_persistence_failed"
    );
    let first_failure = notifications.borrow().as_ref().unwrap_err().message.clone();
    application
        .send_attempt_event(AttemptEventDraft {
            event_id: Uuid::new_v4().to_string(),
            attempt: assignment.attempt.clone().unwrap(),
            event: failed(),
        })
        .await
        .unwrap_err();

    // A later success must not overwrite/coalesce the undurable error.
    report_resource(&application, &assignment).await;
    assert_eq!(
        notifications.borrow().as_ref().unwrap_err().message,
        first_failure
    );
    let mut runtime = EndpointRuntime::new(journal.clone(), application.clone(), notifications);
    // Offline credential-refresh retries check the same status without starting
    // a session. Reading it must not clear the failure for the next check/drain.
    assert_persistence_failure(runtime.check_terminal_reporting().unwrap_err());
    let error = runtime
        .run_session(
            config(&application, "invalid endpoint: must not connect".into()),
            CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert_persistence_failure(error);
    assert!(application
        .active
        .lock()
        .await
        .contains_key(&identity.dispatch_id));
    assert!(journal
        .recover()
        .await
        .unwrap()
        .events
        .iter()
        .all(|e| e.event_kind == "attempt_resource_created"));
}

#[tokio::test]
async fn shutdown_preserves_reporting_failure_after_journal_recovery_and_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let (application, notifications) = test_application(
        directory.path(),
        journal.clone(),
        ResourceSupervisor::new(journal.clone(), None),
    );
    let identity = identity();
    let assignment = process_assignment(&identity);
    insert_unlaunched(&application, assignment.clone()).await;
    for _ in 0..64 {
        report_resource(&application, &assignment).await;
    }
    reject_writes(&journal, "attempt_failed");
    let report = tokio::time::timeout(
        Duration::from_secs(1),
        application.finish_dispatch(&identity.dispatch_id, failed()),
    )
    .await
    .expect("reporting must not wait for shutdown");
    assert_eq!(report.unwrap_err().code, "terminal_persistence_failed");
    // Let shutdown persist its infrastructure failure and clean the worker.
    // Recovery of the journal must not erase the earlier reporting error.
    rusqlite::Connection::open(journal.state_dir().join("endpoint-journal.sqlite3"))
        .unwrap()
        .execute_batch("DROP TRIGGER reject_attempt_failure")
        .unwrap();
    let mut runtime = EndpointRuntime::new(journal, application.clone(), notifications);
    assert_persistence_failure(
        runtime
            .drain_application(Duration::from_secs(1))
            .await
            .unwrap_err(),
    );
    assert!(
        application.active.lock().await.is_empty(),
        "successful cleanup must not erase the reporting failure"
    );
    assert_eq!(application.snapshot().available_slots, 0);
}

#[tokio::test]
async fn cancellation_reports_journal_failure_without_waiting_for_its_runtime_caller() {
    let directory = tempfile::tempdir().unwrap();
    let journal = EndpointJournal::open(directory.path()).unwrap();
    let (application, status) = test_application(
        directory.path(),
        journal.clone(),
        ResourceSupervisor::new(journal.clone(), None),
    );
    let identity = identity();
    let assignment = process_assignment(&identity);
    insert_unlaunched(&application, assignment.clone()).await;
    report_resource(&application, &assignment).await;
    reject_writes(&journal, "attempt_killed");
    // The runtime awaits cancellation inline. It cannot consume notifications
    // until this call returns, even if a success notification is already pending.
    let error = tokio::time::timeout(
        Duration::from_secs(1),
        application.cancel_one(&identity.dispatch_id, "server_cancelled"),
    )
    .await
    .expect("cancellation must not deadlock its reader")
    .unwrap_err();
    assert_eq!(error.code, "terminal_persistence_failed");
    assert_eq!(status.borrow().as_ref().unwrap_err().code, error.code);
    assert!(!application.active.lock().await[&identity.dispatch_id].terminal_durable);
}

#[derive(Clone)]
struct ReportingGateway {
    events: mpsc::Sender<AttemptEvent>,
}

#[tonic::async_trait]
impl EndpointGatewayService for ReportingGateway {
    type EndpointSessionStream = ReceiverStream<Result<EndpointSessionResponse, Status>>;

    async fn endpoint_session(
        &self,
        request: Request<Streaming<EndpointSessionRequest>>,
    ) -> Result<Response<Self::EndpointSessionStream>, Status> {
        let events = self.events.clone();
        let (sender, receiver) = mpsc::channel(16);
        let mut inbound = request.into_inner();
        tokio::spawn(async move {
            let endpoint_session_request::Body::Hello(hello) =
                inbound.message().await.unwrap().unwrap().body.unwrap()
            else {
                panic!("Hello required")
            };
            let fence = SessionFence {
                compute_endpoint_id: hello.compute_endpoint_id,
                connection_generation: hello.connection_generation,
                transport_session_id: Uuid::new_v4().to_string(),
            };
            let send = |body| sender.send(Ok(EndpointSessionResponse { body: Some(body) }));
            send(endpoint_session_response::Body::HelloAck(HelloAck {
                transport_session_id: fence.transport_session_id.clone(),
                protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
                lease_ttl_seconds: 60,
                heartbeat_interval_seconds: 1,
                credential_expires_unix_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64
                    + 3_600_000,
            }))
            .await
            .unwrap();
            let endpoint_session_request::Body::ReconcileSnapshot(snapshot) =
                inbound.message().await.unwrap().unwrap().body.unwrap()
            else {
                panic!("snapshot required")
            };
            let reconciliation_id = Uuid::new_v4().to_string();
            send(endpoint_session_response::Body::ReconcilePlan(
                ReconcilePlan {
                    reconciliation_id: reconciliation_id.clone(),
                    snapshot_id: snapshot.snapshot_id,
                    replay_attempt_event_ids: snapshot.unacked_attempt_event_ids,
                attempts: snapshot.active_attempts.into_iter().map(|attempt| {
                    athena_proto::runtime::endpoint::v1::AttemptReconcileAction {
                        execution_attempt_id: attempt.execution_attempt_id.clone(),
                        dispatch_id: attempt.dispatch_id.clone(),
                        disposition: athena_proto::runtime::endpoint::v1::AttemptReconcileDisposition::Continue.into(),
                        attempt_fence: Some(AttemptFence {
                            execution_attempt_id: attempt.execution_attempt_id,
                            dispatch_id: attempt.dispatch_id,
                            compute_endpoint_backend_id: attempt.compute_endpoint_backend_id,
                            dispatch_token: "dispatch-capability".into(),
                        }),
                        reason: None,
                    }
                }).collect(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
            assert!(matches!(
                inbound.message().await.unwrap().unwrap().body,
                Some(endpoint_session_request::Body::ReconcileApplied(_))
            ));
            send(endpoint_session_response::Body::ReconcileActivated(
                ReconcileActivated {
                    fence: Some(fence.clone()),
                    reconciliation_id,
                },
            ))
            .await
            .unwrap();
            while let Ok(Some(frame)) = inbound.message().await {
                if let Some(endpoint_session_request::Body::AttemptEvent(event)) = frame.body {
                    assert_eq!(event.fence, Some(fence.clone()));
                    send(endpoint_session_response::Body::AttemptEventAck(
                        AttemptEventAck {
                            event_id: event.event_id.clone(),
                            disposition: DurableAckDisposition::Applied.into(),
                        },
                    ))
                    .await
                    .unwrap();
                    events.send(event).await.unwrap();
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

async fn gateway() -> (
    String,
    mpsc::Receiver<AttemptEvent>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (events, received) = mpsc::channel(16);
    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(EndpointGatewayServiceServer::new(ReportingGateway {
                events,
            }))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    (format!("http://{address}"), received, server)
}

#[tokio::test]
async fn persisted_outcome_replays_after_disconnection_and_is_acknowledged() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let directory = tempfile::tempdir().unwrap();
            let journal = EndpointJournal::open(directory.path()).unwrap();
            let (application, notifications) = test_application(
                directory.path(),
                journal.clone(),
                ResourceSupervisor::new(journal.clone(), None),
            );
            let event_id = Uuid::new_v4().to_string();
            let outcome = failed();
            journal
                .record_connection(crate::journal::ConnectionFact {
                    endpoint_id: application.config.compute_endpoint_id.clone(),
                    boot_id: Uuid::new_v4().to_string(),
                    connection_generation: 7,
                    transport_session_id: None,
                    role: crate::journal::EndpointRole::Sync,
                })
                .await
                .unwrap();
            application
                .send_attempt_event(AttemptEventDraft {
                    event_id: event_id.clone(),
                    attempt: process_assignment(&identity()).attempt.unwrap(),
                    event: outcome.clone(),
                })
                .await
                .unwrap();
            let (url, mut received, server) = gateway().await;
            let mut runtime =
                EndpointRuntime::new(journal.clone(), application.clone(), notifications);
            let shutdown = CancellationToken::new();
            let stop = shutdown.clone();
            let mut session = tokio::task::spawn_local(async move {
                runtime.run_session(config(&application, url), stop).await
            });
            let replayed = tokio::select! {
                event = received.recv() => event.expect("replayed event"),
                result = &mut session => panic!("runtime exited before replay: {result:?}"),
                _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("replay timed out"),
            };
            assert_eq!(replayed.event_id, event_id);
            assert_eq!(replayed.event, Some(outcome));
            tokio::time::timeout(Duration::from_secs(5), async {
                while !journal.recover().await.unwrap().events.is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            shutdown.cancel();
            tokio::time::timeout(Duration::from_secs(5), session)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            server.abort();
        })
        .await;
}

#[tokio::test]
async fn process_and_container_watchers_escalate_real_journal_failures() {
    tokio::task::LocalSet::new()
        .run_until(async {
            for backend in [ExecutionBackend::Process, ExecutionBackend::Docker] {
                let directory = tempfile::tempdir().unwrap();
                let journal = EndpointJournal::open(directory.path()).unwrap();
                let fixture = execution_workspace(directory.path(), &journal);
                let (application, notifications) = test_application_with_commands(
                    directory.path(),
                    journal.clone(),
                    ResourceSupervisor::new(journal.clone(), None),
                    Some(fixture.commands.clone()),
                );
                let (url, mut received, server) = gateway().await;
                let (activated, mut activation) = tokio::sync::watch::channel(false);
                let options = config(&application, url).notify_activation(activated);
                let mut runtime =
                    EndpointRuntime::new(journal.clone(), application.clone(), notifications);
                let session = tokio::task::spawn_local(async move {
                    runtime.run_session(options, CancellationToken::new()).await
                });
                tokio::time::timeout(Duration::from_secs(5), activation.changed())
                    .await
                    .unwrap()
                    .unwrap();
                reject_writes(&journal, "attempt_failed");
                let identity = identity();
                let mut assignment = launchable_process_assignment(&identity, &fixture);
                assignment.executable =
                    Some(athena_proto::runtime::endpoint::v1::ExecutionExecutable {
                        kind: "sdk_block".into(),
                        language: "python".into(),
                        ..Default::default()
                    });
                insert_unlaunched(&application, assignment.clone()).await;
                if backend == ExecutionBackend::Process {
                    let Some(attempt_launch::Backend::Process(launch)) =
                        assignment.launch.as_mut().unwrap().backend.as_mut()
                    else {
                        unreachable!()
                    };
                    launch.executable_prefix = vec!["/bin/sh".into(), "-c".into(), "exit 7".into()];
                    application.launch_process(assignment).await.unwrap();
                } else {
                    // Exercise the actual container watcher with a deterministic monitor
                    // failure (missing Docker host), without requiring a Docker daemon.
                    let resource = ManagedResource {
                        resource_id: identity.dispatch_id.clone(),
                        owner: crate::journal::ResourceOwner::Attempt {
                            attempt: crate::journal::AttemptResourceOwner {
                                run_id: identity.run_id.clone(),
                                node_id: identity.node_id.clone(),
                                attempt_id: identity.attempt_id.clone(),
                                dispatch_id: identity.dispatch_id.clone(),
                                compute_endpoint_backend_id: identity
                                    .compute_endpoint_backend_id
                                    .clone(),
                            },
                        },
                        execution_generation: 7,
                        identity: ManagedResourceIdentity::Docker {
                            docker_host: "unix:///unused".into(),
                            container_id: "test-container".into(),
                            ownership_label: "test".into(),
                        },
                    };
                    application
                        .resource_created(&assignment, resource, CancellationToken::new())
                        .await
                        .unwrap();
                }
                assert_persistence_failure(
                    tokio::time::timeout(Duration::from_secs(5), session)
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap_err(),
                );
                let active = application.active.lock().await;
                let execution = &active[&identity.dispatch_id];
                assert!(!execution.terminal_durable);
                assert!(
                    execution.resource.is_some(),
                    "failed persistence must retain cleanup ownership"
                );
                if let Some(worktree) = &execution.execution_worktree {
                    assert!(worktree.path().exists());
                }
                drop(active);
                assert!(journal
                    .recover()
                    .await
                    .unwrap()
                    .events
                    .iter()
                    .all(|e| e.event_kind == "attempt_resource_created"));
                while let Ok(event) = received.try_recv() {
                    assert!(matches!(
                        event.event,
                        Some(attempt_event::Event::ResourceCreated(_))
                    ));
                }
                server.abort();
            }
        })
        .await;
}
