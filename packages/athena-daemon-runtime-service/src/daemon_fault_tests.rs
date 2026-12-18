use athena_proto::transport::CURRENT_ENDPOINT_PROTOCOL_REVISION;
use std::{
    env,
    future::pending,
    ops::{Deref, DerefMut},
    path::{Path, PathBuf},
    pin::Pin,
    process::{Child, Command, ExitStatus, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use athena_proto::{
    endpoint_command_payload_digest,
    runtime::endpoint::v1::{
        command_result, endpoint_command, endpoint_gateway_service_server::EndpointGatewayService,
        endpoint_gateway_service_server::EndpointGatewayServiceServer, endpoint_session_request,
        endpoint_session_response, CommandAcceptedAck, CommandReconcileAction,
        CommandReconcileDisposition, CommandResult, CommandResultAck, DurableAckDisposition,
        EmptyCommandResult, EndpointCommand, EndpointRole, EndpointSessionRequest,
        EndpointSessionResponse, EnsureMaterializationCommand, GetWorkspaceRegistryCommand, Hello,
        HelloAck, MaterializationFence, ReconcileActivated, ReconcilePlan, SessionFence,
        StartProcessSessionCommand,
    },
};
use serde_json::{json, Value};
use tokio::{
    net::TcpListener,
    sync::{mpsc, Mutex},
};
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_util::sync::CancellationToken;
use tonic::{transport::Server, Request, Response, Status, Streaming};
use uuid::Uuid;

mod connection;

use crate::{
    endpoint_application::{EndpointCommandHandler, EndpointWorkspaceRegistration},
    endpoint_runtime::{
        EndpointApplicationError, EndpointRuntime, EndpointRuntimeApplication,
        EndpointRuntimeConfig, EndpointRuntimeSnapshot,
    },
    endpoint_transport::{EndpointConnectRequest, EndpointRecoveryState},
    journal::{EndpointJournal, EndpointRole as JournalEndpointRole},
};

const CHILD_MODE: &str = "ATHENA_DAEMON_FAULT_CHILD_MODE";
const CHILD_TEST: &str = "daemon_fault_tests::daemon_fault_child_entry";
const TIMEOUT: Duration = Duration::from_secs(15);

#[test]
fn daemon_fault_child_entry() {
    let Ok(mode) = env::var(CHILD_MODE) else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("fault-child Tokio runtime");
    runtime.block_on(async move {
        match mode.as_str() {
            "own_process_session" => own_process_session().await,
            "reconcile_process_sessions" => reconcile_process_sessions().await,
            "run_endpoint_runtime" => run_endpoint_runtime().await,
            other => panic!("unknown daemon fault-child mode {other}"),
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_daemon_restart_reaps_owned_process_group_and_retires_its_journal() {
    let fixture = FaultWorkspace::new();
    let state_dir = fixture.root.path().join("process-journal");
    let ready_path = fixture.root.path().join("process-ready.json");
    let report_path = fixture.root.path().join("process-reconciled.json");
    let grandchild_path = fixture.workspace.join(".fault-grandchild.pid");
    let process_session_id = Uuid::new_v4().to_string();

    let mut owner = spawn_fault_child(
        "own_process_session",
        &[
            ("ATHENA_FAULT_STATE_DIR", state_dir.as_path()),
            ("ATHENA_FAULT_READY_PATH", ready_path.as_path()),
            ("ATHENA_FAULT_GRANDCHILD_PATH", grandchild_path.as_path()),
            (
                "ATHENA_FAULT_PROCESS_SESSION_ID",
                Path::new(&process_session_id),
            ),
        ],
        fixture.child_environment(),
    );
    let ready = wait_for_json_or_child(&ready_path, &mut owner).await;
    assert_eq!(ready["state"], "running");
    assert_eq!(ready["process_session_id"], process_session_id);
    let process_group_id = json_i32(&ready, "process_group_id");
    let grandchild_pid = json_i32(&ready, "grandchild_pid");
    let mut cleanup = ProcessGroupCleanup::new(process_group_id);
    assert!(
        process_exists(grandchild_pid),
        "owned descendant never started"
    );

    kill_daemon(&mut owner).await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        process_exists(grandchild_pid),
        "the deliberately surviving process-group member disappeared before restart recovery"
    );

    let mut replacement = spawn_fault_child(
        "reconcile_process_sessions",
        &[
            ("ATHENA_FAULT_STATE_DIR", state_dir.as_path()),
            ("ATHENA_FAULT_REPORT_PATH", report_path.as_path()),
        ],
        fixture.child_environment(),
    );
    let status = wait_for_child(&mut replacement).await;
    assert_child_success(&mut replacement, status);
    let report = wait_for_json(&report_path).await;
    assert_eq!(report["remaining_process_sessions"], 0);
    assert!(
        wait_until(|| !process_exists(grandchild_pid), Duration::from_secs(5)).await,
        "replacement daemon did not reap the recovered process group"
    );
    cleanup.disarm();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn killed_after_result_send_restart_replays_exact_result_then_ack_retires_once() {
    let root = tempfile::tempdir().expect("fault-test directory");
    let state_dir = root.path().join("result-journal");
    let report_path = root.path().join("result-replayed.json");
    let endpoint_id = Uuid::new_v4().to_string();
    let command_id = Uuid::new_v4().to_string();
    let generation = 7_u64;
    let command = endpoint_command(command_id.clone(), generation);

    let (observations_tx, mut observations_rx) = mpsc::channel(4);
    let gateway = FaultGateway {
        state: Arc::new(FaultGatewayState {
            liveness: None,
            connections: AtomicUsize::new(0),
            command,
            first_result: Mutex::new(None),
            observations: observations_tx,
        }),
    };
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fault gateway listener");
    let address = listener.local_addr().expect("fault gateway address");
    let server_shutdown = CancellationToken::new();
    let server_task = tokio::spawn(
        Server::builder()
            .add_service(EndpointGatewayServiceServer::new(gateway))
            .serve_with_incoming_shutdown(
                TcpListenerStream::new(listener),
                server_shutdown.clone().cancelled_owned(),
            ),
    );
    let gateway_uri = format!("http://{address}");

    let mut first_daemon = spawn_fault_child(
        "run_endpoint_runtime",
        &[
            ("ATHENA_FAULT_STATE_DIR", state_dir.as_path()),
            ("ATHENA_FAULT_GATEWAY_URI", Path::new(&gateway_uri)),
            ("ATHENA_FAULT_ENDPOINT_ID", Path::new(&endpoint_id)),
            ("ATHENA_FAULT_CONNECTION_GENERATION", Path::new("7")),
        ],
        Vec::new(),
    );
    let first = next_observation(&mut observations_rx).await;
    let GatewayObservation::FirstResult(first_result) = first else {
        panic!("expected first unacknowledged result, received {first:?}");
    };
    assert_eq!(first_result.command_id, command_id);
    assert!(matches!(
        first_result.outcome,
        Some(command_result::Outcome::Completed(_))
    ));
    kill_daemon(&mut first_daemon).await;

    let mut replacement = spawn_fault_child(
        "run_endpoint_runtime",
        &[
            ("ATHENA_FAULT_STATE_DIR", state_dir.as_path()),
            ("ATHENA_FAULT_GATEWAY_URI", Path::new(&gateway_uri)),
            ("ATHENA_FAULT_ENDPOINT_ID", Path::new(&endpoint_id)),
            ("ATHENA_FAULT_CONNECTION_GENERATION", Path::new("7")),
            ("ATHENA_FAULT_REPORT_PATH", report_path.as_path()),
        ],
        Vec::new(),
    );
    let replay = next_observation(&mut observations_rx).await;
    let GatewayObservation::ReplayedResult(replayed) = replay else {
        panic!("expected recovered result replay, received {replay:?}");
    };
    assert_eq!(replayed.command_id, first_result.command_id);
    assert_eq!(replayed.result_id, first_result.result_id);
    assert_eq!(replayed.outcome, first_result.outcome);

    let status = wait_for_child(&mut replacement).await;
    assert_child_success(&mut replacement, status);
    let report = wait_for_json(&report_path).await;
    assert_eq!(report["remaining_commands"], 0);
    assert_eq!(report["acknowledgement_callbacks"], 1);

    server_shutdown.cancel();
    server_task
        .await
        .expect("fault gateway task")
        .expect("fault gateway server");
}

async fn own_process_session() {
    let fixture = ChildWorkspace::from_environment();
    let state_dir = required_path("ATHENA_FAULT_STATE_DIR");
    let ready_path = required_path("ATHENA_FAULT_READY_PATH");
    let grandchild_path = required_path("ATHENA_FAULT_GRANDCHILD_PATH");
    let process_session_id = required_string("ATHENA_FAULT_PROCESS_SESSION_ID");
    let journal = EndpointJournal::open(&state_dir).expect("owner journal");
    let handler = fixture.handler(journal.clone());
    let fence = fixture.fence();

    let ensured = handler
        .handle_command(handler_command(
            endpoint_command::Payload::EnsureMaterialization(EnsureMaterializationCommand {
                materialization: Some(fence.clone()),
                commit_sha: fixture.head.clone(),
                requested_path: Some(fixture.workspace.display().to_string()),
            }),
        ))
        .await
        .expect("ensure owner materialization");
    assert!(matches!(
        ensured,
        command_result::Outcome::Materialization(_)
    ));

    let shell = "'/bin/sh' -c 'trap \"\" TERM HUP; echo $$ > .fault-grandchild.pid; while :; do sleep 1; done' & wait";
    let started = handler
        .handle_command(handler_command(
            endpoint_command::Payload::StartProcessSession(StartProcessSessionCommand {
                materialization: Some(fence),
                process_session_id: process_session_id.clone(),
                cmd: shell.to_owned(),
                workdir: None,
                tty: false,
                yield_time_ms: 250,
            }),
        ))
        .await
        .expect("start owned process session");
    assert!(matches!(
        started,
        command_result::Outcome::ProcessSession(_)
    ));
    let grandchild_pid = wait_for_pid_file(&grandchild_path).await;
    let snapshot = journal.recover().await.expect("recover live process row");
    let row = snapshot
        .process_sessions
        .iter()
        .find(|row| row.process_session_id == process_session_id)
        .expect("durable running process session");
    write_json(
        &ready_path,
        json!({
            "process_session_id": row.process_session_id,
            "state": row.state,
            "pid": row.pid,
            "process_group_id": row.process_group_id,
            "grandchild_pid": grandchild_pid,
        }),
    );
    pending::<()>().await;
}

async fn reconcile_process_sessions() {
    let fixture = ChildWorkspace::from_environment();
    let state_dir = required_path("ATHENA_FAULT_STATE_DIR");
    let report_path = required_path("ATHENA_FAULT_REPORT_PATH");
    let journal = EndpointJournal::open(&state_dir).expect("replacement journal");
    let handler = fixture.handler(journal.clone());
    handler
        .reconcile_process_sessions()
        .await
        .expect("replacement process-session reconciliation");
    let snapshot = journal
        .recover()
        .await
        .expect("recovered replacement journal");
    write_json(
        &report_path,
        json!({"remaining_process_sessions": snapshot.process_sessions.len()}),
    );
}

async fn run_endpoint_runtime() {
    let state_dir = required_path("ATHENA_FAULT_STATE_DIR");
    let gateway_uri = required_string("ATHENA_FAULT_GATEWAY_URI");
    let endpoint_id = required_string("ATHENA_FAULT_ENDPOINT_ID");
    let generation = required_string("ATHENA_FAULT_CONNECTION_GENERATION")
        .parse::<u64>()
        .expect("connection generation");
    let report_path = env::var_os("ATHENA_FAULT_REPORT_PATH").map(PathBuf::from);
    let journal = EndpointJournal::open(&state_dir).expect("runtime journal");
    let application = Arc::new(FaultRuntimeApplication::default());
    let (terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
    let mut runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);
    let hello = Hello {
        compute_endpoint_id: endpoint_id,
        machine_id: "fault-test-machine".to_owned(),
        connection_generation: generation,
        role: EndpointRole::Sync.into(),
        endpoint_version: "fault-test-version".to_owned(),
        protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
        ..Hello::default()
    };
    let config = EndpointRuntimeConfig::with_defaults(
        EndpointConnectRequest {
            gateway_uri,
            access_token: "fault-test-token".to_owned(),
            hello,
            recovery: EndpointRecoveryState {
                snapshot_id: Uuid::new_v4().to_string(),
                active_attempts: Vec::new(),
                commands: Vec::new(),
                unacked_attempt_event_ids: Vec::new(),
            },
        },
        Uuid::new_v4(),
        JournalEndpointRole::Sync,
    );
    let result = runtime.run_session(config, CancellationToken::new()).await;
    drop(terminal_tx);
    if let Some(report_path) = report_path {
        let recovered = journal.recover().await.expect("post-ACK journal");
        write_json(
            &report_path,
            json!({
                "remaining_commands": recovered.commands.len(),
                "acknowledgement_callbacks": application.acknowledgements.load(Ordering::SeqCst),
                "runtime_exit": result.map(|()| "ok".to_owned()).unwrap_or_else(|error| error.to_string()),
            }),
        );
    } else if let Err(error) = result {
        panic!("first runtime exited before the injected crash: {error}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_workspace_refresh_does_not_starve_heartbeats_or_work_claims() {
    assert_runtime_liveness(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_recovery_heartbeats_without_claiming_work_until_activation() {
    assert_runtime_liveness(true, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_recovery_is_cancellable() {
    assert_runtime_liveness(true, true).await;
}

async fn assert_runtime_liveness(stall_recovery: bool, shutdown_during_recovery: bool) {
    tokio::task::LocalSet::new()
        .run_until(async {
            let directory = tempfile::tempdir().unwrap();
            let journal = EndpointJournal::open(directory.path()).unwrap();
            if stall_recovery {
                let dispatch_id = Uuid::new_v4().to_string();
                journal.begin_launch(crate::journal::LaunchIntent {
                    resource_id: dispatch_id.clone(),
                    owner: crate::journal::ResourceOwner::Attempt { attempt: crate::journal::AttemptResourceOwner {
                        run_id: Uuid::new_v4().to_string(),
                        node_id: Uuid::new_v4().to_string(),
                        attempt_id: Uuid::new_v4().to_string(),
                        dispatch_id,
                        compute_endpoint_backend_id: Uuid::new_v4().to_string(),
                    } },
                    execution_generation: 1,
                    resource_kind: crate::journal::ManagedResourceKind::Process,
                    resource_name: None,
                    docker_host: None,
                }).await.unwrap();
            }
            let application = Arc::new(FaultRuntimeApplication {
                stall_refresh: true,
                pending_journal: stall_recovery.then(|| journal.clone()),
                ..Default::default()
            });
            let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
            let mut runtime = EndpointRuntime::new(journal.clone(), application.clone(), terminal_rx);
            let (observations, mut received) = mpsc::channel(16);
            let (errors, mut errors_rx) = mpsc::channel(1);
            let gateway = FaultGateway {
                state: Arc::new(FaultGatewayState {
                    liveness: Some(observations),
                    connections: AtomicUsize::new(0),
                    command: EndpointCommand::default(),
                    first_result: Mutex::new(None),
                    observations: errors,
                }),
            };
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let server_stop = CancellationToken::new();
            let server = tokio::spawn(
                Server::builder()
                    .add_service(EndpointGatewayServiceServer::new(gateway))
                    .serve_with_incoming_shutdown(
                        TcpListenerStream::new(listener),
                        server_stop.clone().cancelled_owned(),
                    ),
            );
            let config = EndpointRuntimeConfig::with_defaults(
                EndpointConnectRequest {
                    gateway_uri: format!("http://{address}"),
                    access_token: "test".into(),
                    hello: Hello {
                        compute_endpoint_id: Uuid::new_v4().to_string(),
                        machine_id: "test".into(),
                        backend: Some(athena_proto::runtime::endpoint::v1::BackendCapability {
                            compute_endpoint_backend_id: Uuid::new_v4().to_string(),
                            backend: athena_proto::execution::v1::ExecutionBackend::Process.into(),
                            ..Default::default()
                        }),
                        connection_generation: 1,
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
                JournalEndpointRole::Sync,
            );
            let shutdown = CancellationToken::new();
            let stop = shutdown.clone();
            let mut task =
                tokio::task::spawn_local(async move { runtime.run_session(config, stop).await });
            if stall_recovery {
                tokio::time::timeout(Duration::from_secs(5), async {
                    for _ in 0..3 {
                        tokio::select! {
                            body = received.recv() => assert!(matches!(body,
                                Some(endpoint_session_request::Body::Heartbeat(_))),
                                "only heartbeats are allowed before recovery finishes: {body:?}"),
                            error = errors_rx.recv() => panic!("gateway error: {error:?}"),
                            result = &mut task => panic!("runtime exited during pending recovery: {result:?}"),
                        }
                    }
                }).await.expect("heartbeats must continue during recovery");
                assert_eq!(journal.recover().await.unwrap().pending_launches.len(), 1);
                if shutdown_during_recovery {
                    shutdown.cancel();
                    let result = tokio::time::timeout(Duration::from_secs(1), task).await.unwrap().unwrap();
                    assert!(matches!(result, Err(crate::endpoint_runtime::EndpointRuntimeError::ShutdownRequested)));
                    assert_eq!(journal.recover().await.unwrap().pending_launches.len(), 1);
                    server_stop.cancel();
                    server.await.unwrap().unwrap();
                    return;
                }
                application.recovery_release.notify_one();
            }
            tokio::time::timeout(Duration::from_secs(10), async {
                let (mut heartbeats, mut claims) = (0, 0);
                while heartbeats < 3 || claims < 3 {
                    let body = tokio::select! {
                        body = received.recv() => body.unwrap(),
                        error = errors_rx.recv() => panic!("gateway error: {error:?}"),
                        result = &mut task => panic!("runtime exited early: {result:?}"),
                    };
                    match body {
                        endpoint_session_request::Body::Heartbeat(frame) => {
                            assert!(
                                frame.repositories.is_empty(),
                                "cached observations must not be refreshed"
                            );
                            assert!(frame.authoring_contexts.is_empty());
                            heartbeats += 1;
                        }
                        endpoint_session_request::Body::WorkClaim(_) => {
                            claims += 1;
                            if claims == 2 {
                                application.capacity.notify_one();
                            }
                            if claims <= 3 {
                                assert_eq!(heartbeats, 1, "pool and capacity wakes must precede the next heartbeat");
                            }
                        }
                        other => panic!("unexpected frame {other:?}"),
                    }
                }
            })
            .await
            .expect("liveness must continue during a stuck observation refresh");
            assert!(journal.recover().await.unwrap().pending_launches.is_empty());
            assert_eq!(
                application.refreshes.load(Ordering::SeqCst),
                2,
                "startup plus one in-flight refresh, no overlapping scans"
            );
            application.refresh_release.notify_one();
            tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    if let endpoint_session_request::Body::Heartbeat(frame) =
                        received.recv().await.unwrap()
                    {
                        if !frame.repositories.is_empty() {
                            break;
                        }
                    }
                }
                loop {
                    if let endpoint_session_request::Body::Heartbeat(frame) =
                        received.recv().await.unwrap()
                    {
                        assert!(
                            frame.repositories.is_empty(),
                            "completed observations are not replayed as fresh"
                        );
                        break;
                    }
                }
            })
            .await
            .expect("completed observations must be published once");
            shutdown.cancel();
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .expect("shutdown must not wait for refresh")
                .unwrap()
                .unwrap();
            server_stop.cancel();
            server.await.unwrap().unwrap();
        })
        .await;
}

#[derive(Default)]
struct FaultRuntimeApplication {
    drains: AtomicUsize,
    acknowledgements: AtomicUsize,
    stall_refresh: bool,
    refreshes: AtomicUsize,
    refresh_release: tokio::sync::Notify,
    capacity: tokio::sync::Notify,
    pending_journal: Option<EndpointJournal>,
    recovery_release: tokio::sync::Notify,
}

impl EndpointRuntimeApplication for FaultRuntimeApplication {
    fn refresh_snapshot(
        &self,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async move {
            if self.refreshes.fetch_add(1, Ordering::SeqCst) > 0 && self.stall_refresh {
                self.refresh_release.notified().await;
            }
            Ok(())
        })
    }

    fn capacity_released(&self) -> Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(self.capacity.notified())
    }

    fn snapshot(&self) -> EndpointRuntimeSnapshot {
        EndpointRuntimeSnapshot {
            available_slots: u32::from(self.stall_refresh),
            repositories: if self.stall_refresh {
                vec![athena_proto::runtime::endpoint::v1::RepositoryObservation::default()]
            } else {
                Vec::new()
            },
            ..Default::default()
        }
    }

    fn handle_command(
        &self,
        _command: EndpointCommand,
    ) -> Pin<
        Box<
            dyn std::future::Future<
                    Output = Result<command_result::Outcome, EndpointApplicationError>,
                > + Send
                + '_,
        >,
    > {
        Box::pin(async { Ok(command_result::Outcome::Completed(EmptyCommandResult {})) })
    }

    fn command_result_acknowledged(
        &self,
        _command_id: String,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async {
            self.acknowledgements.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }

    fn accept_assignment(
        &self,
        _assignment: athena_proto::runtime::endpoint::v1::AttemptAssignment,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async { Ok(()) })
    }

    fn cancel_dispatch(
        &self,
        _dispatch_id: String,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async { Ok(()) })
    }

    fn continue_live(
        &self,
        _attempt: athena_proto::runtime::endpoint::v1::ActiveAttempt,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async { Ok(()) })
    }

    fn discard_live(
        &self,
        _dispatch_id: String,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async { Ok(()) })
    }

    fn cleanup_recovered(
        &self,
        _resource: crate::journal::ManagedResource,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async { Ok(()) })
    }

    fn cleanup_pending_launch(
        &self,
        pending: crate::journal::PendingLaunch,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async move {
            let journal = self
                .pending_journal
                .as_ref()
                .expect("pending cleanup journal");
            self.recovery_release.notified().await;
            journal
                .mark_launch_cleaned(pending.intent.resource_id)
                .await
                .unwrap();
            Ok(())
        })
    }

    fn cleanup_fresh_process_execution_state(
        &self,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async { Ok(()) })
    }

    fn begin_drain(
        &self,
        _grace: Duration,
    ) -> Pin<Box<dyn std::future::Future<Output = Result<(), EndpointApplicationError>> + Send + '_>>
    {
        Box::pin(async {
            self.drains.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

#[derive(Clone)]
struct FaultGateway {
    state: Arc<FaultGatewayState>,
}

struct FaultGatewayState {
    liveness: Option<mpsc::Sender<endpoint_session_request::Body>>,
    connections: AtomicUsize,
    command: EndpointCommand,
    first_result: Mutex<Option<CommandResult>>,
    observations: mpsc::Sender<GatewayObservation>,
}

#[derive(Debug)]
enum GatewayObservation {
    FirstResult(CommandResult),
    ReplayedResult(CommandResult),
    Failure(String),
}

#[tonic::async_trait]
impl EndpointGatewayService for FaultGateway {
    type EndpointSessionStream = ReceiverStream<Result<EndpointSessionResponse, Status>>;

    async fn endpoint_session(
        &self,
        request: Request<Streaming<EndpointSessionRequest>>,
    ) -> Result<Response<Self::EndpointSessionStream>, Status> {
        let connection = self.state.connections.fetch_add(1, Ordering::SeqCst);
        let state = self.state.clone();
        let mut inbound = request.into_inner();
        let (outbound, receiver) = mpsc::channel(16);
        tokio::spawn(async move {
            if let Err(error) =
                serve_fault_connection(connection, state.clone(), &mut inbound, &outbound).await
            {
                let _ = state
                    .observations
                    .send(GatewayObservation::Failure(error.clone()))
                    .await;
                let _ = outbound.send(Err(Status::internal(error))).await;
            }
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

async fn serve_fault_connection(
    connection: usize,
    state: Arc<FaultGatewayState>,
    inbound: &mut Streaming<EndpointSessionRequest>,
    outbound: &mpsc::Sender<Result<EndpointSessionResponse, Status>>,
) -> Result<(), String> {
    let endpoint_session_request::Body::Hello(hello) = next_request(inbound).await? else {
        return Err("Hello was not the first frame".to_owned());
    };
    let transport_session_id = Uuid::new_v4().to_string();
    let fence = SessionFence {
        compute_endpoint_id: hello.compute_endpoint_id.clone(),
        connection_generation: hello.connection_generation,
        transport_session_id: transport_session_id.clone(),
    };
    send_response(
        outbound,
        endpoint_session_response::Body::HelloAck(HelloAck {
            transport_session_id,
            protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
            lease_ttl_seconds: 120,
            heartbeat_interval_seconds: if state.liveness.is_some() { 1 } else { 60 },
            credential_expires_unix_ms: unix_time_millis() + 3_600_000,
        }),
    )
    .await?;
    let endpoint_session_request::Body::ReconcileSnapshot(snapshot) = next_request(inbound).await?
    else {
        return Err("ReconcileSnapshot did not follow HelloAck".to_owned());
    };
    if snapshot.fence.as_ref() != Some(&fence) {
        return Err("recovery snapshot used the wrong transport fence".to_owned());
    }
    let reconciliation_id = Uuid::new_v4().to_string();
    let commands = match connection {
        0 => {
            if !snapshot.commands.is_empty() {
                return Err("first daemon unexpectedly recovered a command".to_owned());
            }
            Vec::new()
        }
        1 => {
            let Some(first) = state.first_result.lock().await.clone() else {
                return Err("replacement connected before the first result".to_owned());
            };
            if snapshot.commands.len() != 1
                || snapshot.commands[0].command_id != first.command_id
                || snapshot.commands[0].result_id.as_deref() != Some(first.result_id.as_str())
            {
                return Err(
                    "replacement recovery snapshot omitted the exact completed result".to_owned(),
                );
            }
            vec![CommandReconcileAction {
                command_id: first.command_id,
                disposition: CommandReconcileDisposition::WaitForResult.into(),
                command: None,
            }]
        }
        _ => return Err(format!("unexpected fault-test connection {connection}")),
    };
    send_response(
        outbound,
        endpoint_session_response::Body::ReconcilePlan(ReconcilePlan {
            reconciliation_id: reconciliation_id.clone(),
            snapshot_id: snapshot.snapshot_id,
            commands,
            ..ReconcilePlan::default()
        }),
    )
    .await?;
    let applied = loop {
        match next_request(inbound).await? {
            endpoint_session_request::Body::ReconcileApplied(applied) => break applied,
            endpoint_session_request::Body::Heartbeat(heartbeat) => {
                if heartbeat.fence.as_ref() != Some(&fence) {
                    return Err("recovery heartbeat used the wrong fence".to_owned());
                }
                if let Some(observations) = &state.liveness {
                    observations
                        .send(endpoint_session_request::Body::Heartbeat(heartbeat))
                        .await
                        .map_err(|_| "liveness receiver closed".to_owned())?;
                }
            }
            _ => return Err("only heartbeats may precede ReconcileApplied".to_owned()),
        }
    };
    if applied.fence.as_ref() != Some(&fence) || applied.reconciliation_id != reconciliation_id {
        return Err("replacement applied a different reconciliation fence".to_owned());
    }
    send_response(
        outbound,
        endpoint_session_response::Body::ReconcileActivated(ReconcileActivated {
            fence: Some(fence.clone()),
            reconciliation_id,
        }),
    )
    .await?;

    if let Some(observations) = &state.liveness {
        let mut first_claim = true;
        while let Ok(body) = next_request(inbound).await {
            if matches!(body, endpoint_session_request::Body::WorkClaim(_)) {
                if first_claim {
                    first_claim = false;
                    // The hint races the initial offer. It must survive until
                    // this reply, even if the gateway found nothing to assign.
                    send_response(
                        outbound,
                        endpoint_session_response::Body::WorkAvailable(Default::default()),
                    )
                    .await?;
                }
                send_response(
                    outbound,
                    endpoint_session_response::Body::WorkAssignments(Default::default()),
                )
                .await?;
            }
            if observations.send(body).await.is_err() {
                break;
            }
        }
        return Ok(());
    }
    if connection == 0 {
        send_response(
            outbound,
            endpoint_session_response::Body::Command(state.command.clone()),
        )
        .await?;
    }
    loop {
        match next_request(inbound).await {
            Ok(endpoint_session_request::Body::CommandAccepted(accepted)) if connection == 0 => {
                if accepted.command_id != state.command.command_id {
                    return Err("daemon accepted the wrong command".to_owned());
                }
                send_response(
                    outbound,
                    endpoint_session_response::Body::CommandAcceptedAck(CommandAcceptedAck {
                        command_id: accepted.command_id,
                    }),
                )
                .await?;
            }
            Ok(endpoint_session_request::Body::CommandResult(result)) if connection == 0 => {
                if result.command_id != state.command.command_id {
                    return Err("daemon completed the wrong command".to_owned());
                }
                *state.first_result.lock().await = Some(result.clone());
                state
                    .observations
                    .send(GatewayObservation::FirstResult(result))
                    .await
                    .map_err(|_| "fault observation receiver closed".to_owned())?;
                while next_request(inbound).await.is_ok() {}
                return Ok(());
            }
            Ok(endpoint_session_request::Body::CommandResult(result)) if connection == 1 => {
                let first = state
                    .first_result
                    .lock()
                    .await
                    .clone()
                    .ok_or_else(|| "first result disappeared".to_owned())?;
                if result.command_id != first.command_id
                    || result.result_id != first.result_id
                    || result.outcome != first.outcome
                {
                    return Err("replacement replayed a different durable result".to_owned());
                }
                send_response(
                    outbound,
                    endpoint_session_response::Body::CommandResultAck(CommandResultAck {
                        command_id: result.command_id.clone(),
                        result_id: result.result_id.clone(),
                        disposition: DurableAckDisposition::Applied.into(),
                    }),
                )
                .await?;
                state
                    .observations
                    .send(GatewayObservation::ReplayedResult(result))
                    .await
                    .map_err(|_| "fault observation receiver closed".to_owned())?;
                tokio::time::sleep(Duration::from_millis(250)).await;
                return Ok(());
            }
            Ok(endpoint_session_request::Body::Heartbeat(_)) => {}
            Ok(other) => return Err(format!("unexpected active frame: {other:?}")),
            Err(error) => return Err(error),
        }
    }
}

async fn next_request(
    inbound: &mut Streaming<EndpointSessionRequest>,
) -> Result<endpoint_session_request::Body, String> {
    let frame = tokio::time::timeout(TIMEOUT, inbound.message())
        .await
        .map_err(|_| "timed out waiting for daemon frame".to_owned())?
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "daemon closed the endpoint stream".to_owned())?;
    frame
        .body
        .ok_or_else(|| "daemon frame omitted its body".to_owned())
}

async fn send_response(
    outbound: &mpsc::Sender<Result<EndpointSessionResponse, Status>>,
    body: endpoint_session_response::Body,
) -> Result<(), String> {
    outbound
        .send(Ok(EndpointSessionResponse { body: Some(body) }))
        .await
        .map_err(|_| "daemon response stream closed".to_owned())
}

fn endpoint_command(command_id: String, generation: u64) -> EndpointCommand {
    let mut command = EndpointCommand {
        command_id,
        target_connection_generation: generation,
        payload: Some(endpoint_command::Payload::GetWorkspaceRegistry(
            GetWorkspaceRegistryCommand {},
        )),
        ..EndpointCommand::default()
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    command
}

fn handler_command(payload: endpoint_command::Payload) -> EndpointCommand {
    EndpointCommand {
        command_id: Uuid::new_v4().to_string(),
        target_connection_generation: 1,
        payload: Some(payload),
        ..EndpointCommand::default()
    }
}

struct FaultWorkspace {
    root: tempfile::TempDir,
    workspace: PathBuf,
    workspace_id: String,
    endpoint_id: String,
    authoring_context_id: String,
    binding_id: String,
    head: String,
}

impl FaultWorkspace {
    fn new() -> Self {
        let root = tempfile::tempdir().expect("fault workspace root");
        let workspace = root.path().join("workspace");
        std::fs::create_dir(&workspace).expect("workspace directory");
        git(&workspace, ["init", "-b", "main"]);
        git(&workspace, ["config", "user.name", "Athena Fault Test"]);
        git(
            &workspace,
            ["config", "user.email", "athena-fault@example.com"],
        );
        std::fs::write(workspace.join("README.md"), "fault fixture\n").expect("workspace fixture");
        git(&workspace, ["add", "README.md"]);
        git(&workspace, ["commit", "-m", "fault fixture"]);
        let head = git(&workspace, ["rev-parse", "HEAD"]);
        Self {
            root,
            workspace,
            workspace_id: Uuid::new_v4().to_string(),
            endpoint_id: Uuid::new_v4().to_string(),
            authoring_context_id: Uuid::new_v4().to_string(),
            binding_id: Uuid::new_v4().to_string(),
            head,
        }
    }

    fn child_environment(&self) -> Vec<(&'static str, &Path)> {
        vec![
            ("ATHENA_FAULT_WORKSPACE", self.workspace.as_path()),
            ("ATHENA_FAULT_WORKSPACE_ID", Path::new(&self.workspace_id)),
            ("ATHENA_FAULT_ENDPOINT_ID", Path::new(&self.endpoint_id)),
            (
                "ATHENA_FAULT_AUTHORING_CONTEXT_ID",
                Path::new(&self.authoring_context_id),
            ),
            ("ATHENA_FAULT_BINDING_ID", Path::new(&self.binding_id)),
            ("ATHENA_FAULT_HEAD", Path::new(&self.head)),
        ]
    }
}

struct ChildWorkspace {
    workspace: PathBuf,
    workspace_id: String,
    endpoint_id: String,
    authoring_context_id: String,
    binding_id: String,
    head: String,
}

impl ChildWorkspace {
    fn from_environment() -> Self {
        Self {
            workspace: required_path("ATHENA_FAULT_WORKSPACE")
                .canonicalize()
                .expect("canonical fault workspace"),
            workspace_id: required_string("ATHENA_FAULT_WORKSPACE_ID"),
            endpoint_id: required_string("ATHENA_FAULT_ENDPOINT_ID"),
            authoring_context_id: required_string("ATHENA_FAULT_AUTHORING_CONTEXT_ID"),
            binding_id: required_string("ATHENA_FAULT_BINDING_ID"),
            head: required_string("ATHENA_FAULT_HEAD"),
        }
    }

    fn handler(&self, journal: EndpointJournal) -> EndpointCommandHandler {
        EndpointCommandHandler::new(
            self.endpoint_id.clone(),
            [EndpointWorkspaceRegistration {
                workspace_id: self.workspace_id.clone(),
                local_path: self.workspace.clone(),
                repo_url: None,
                canonical_remote_name: "origin".to_owned(),
            }],
            crate::control_client::ControlClient::new(
                "http://127.0.0.1:1",
                Some("test".to_owned()),
            )
            .unwrap(),
            CancellationToken::new(),
            crate::lifecycle::ResourceSupervisor::new(journal, None),
        )
        .expect("fault-test command handler")
    }

    fn fence(&self) -> MaterializationFence {
        MaterializationFence {
            workspace_id: self.workspace_id.clone(),
            authoring_context_id: self.authoring_context_id.clone(),
            context_materialization_binding_id: self.binding_id.clone(),
            branch_name: "main".to_owned(),
        }
    }
}

fn spawn_fault_child(
    mode: &str,
    environment: &[(&str, &Path)],
    additional_environment: Vec<(&str, &Path)>,
) -> FaultChild {
    let mut command = Command::new(env::current_exe().expect("current daemon test executable"));
    command
        .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
        .env(CHILD_MODE, mode)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (name, value) in environment.iter().chain(additional_environment.iter()) {
        command.env(name, value.as_os_str());
    }
    FaultChild {
        inner: command.spawn().expect("spawn daemon fault child"),
    }
}

struct FaultChild {
    inner: Child,
}

impl Deref for FaultChild {
    type Target = Child;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for FaultChild {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
    }
}

impl Drop for FaultChild {
    fn drop(&mut self) {
        if self.inner.try_wait().ok().flatten().is_none() {
            let _ = self.inner.kill();
            let _ = self.inner.wait();
        }
    }
}

async fn kill_daemon(child: &mut FaultChild) {
    let pid = i32::try_from(child.id()).expect("daemon child PID fits i32");
    // SAFETY: this is the exact subprocess owned by the test.
    assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
    let status = wait_for_child(child).await;
    assert!(!status.success(), "SIGKILLed daemon unexpectedly succeeded");
}

async fn wait_for_child(child: &mut FaultChild) -> ExitStatus {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Some(status) = child.try_wait().expect("inspect daemon child") {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("daemon fault child timed out")
}

fn assert_child_success(child: &mut FaultChild, status: ExitStatus) {
    if status.success() {
        return;
    }
    let stdout = child
        .stdout
        .take()
        .map(|mut stream| {
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut stream, &mut bytes).expect("child stdout");
            String::from_utf8_lossy(&bytes).into_owned()
        })
        .unwrap_or_default();
    let stderr = child
        .stderr
        .take()
        .map(|mut stream| {
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut stream, &mut bytes).expect("child stderr");
            String::from_utf8_lossy(&bytes).into_owned()
        })
        .unwrap_or_default();
    panic!("daemon fault child failed ({status}):\nstdout:\n{stdout}\nstderr:\n{stderr}");
}

async fn next_observation(receiver: &mut mpsc::Receiver<GatewayObservation>) -> GatewayObservation {
    let observation = tokio::time::timeout(TIMEOUT, receiver.recv())
        .await
        .expect("fault gateway observation timed out")
        .expect("fault gateway observation channel closed");
    match observation {
        GatewayObservation::Failure(error) => panic!("fault gateway failed: {error}"),
        other => other,
    }
}

async fn wait_for_json(path: &Path) -> Value {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(bytes) = tokio::fs::read(path).await {
                if let Ok(value) = serde_json::from_slice(&bytes) {
                    return value;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()))
}

async fn wait_for_json_or_child(path: &Path, child: &mut FaultChild) -> Value {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(bytes) = tokio::fs::read(path).await {
                if let Ok(value) = serde_json::from_slice(&bytes) {
                    return value;
                }
            }
            if let Some(status) = child.try_wait().expect("inspect daemon fault owner") {
                assert_child_success(child, status);
                panic!(
                    "daemon fault owner exited without writing {}",
                    path.display()
                );
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()))
}

async fn wait_for_pid_file(path: &Path) -> i32 {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(raw) = tokio::fs::read_to_string(path).await {
                if let Ok(pid) = raw.trim().parse() {
                    return pid;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {}", path.display()))
}

async fn wait_until(predicate: impl Fn() -> bool, duration: Duration) -> bool {
    tokio::time::timeout(duration, async {
        loop {
            if predicate() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or(false)
}

fn process_exists(pid: i32) -> bool {
    // SAFETY: signal zero observes the exact test-owned PID without signaling it.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

struct ProcessGroupCleanup {
    process_group_id: i32,
    armed: bool,
}

impl ProcessGroupCleanup {
    fn new(process_group_id: i32) -> Self {
        Self {
            process_group_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ProcessGroupCleanup {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // SAFETY: the process group was created by this test's process session.
        unsafe {
            libc::kill(-self.process_group_id, libc::SIGKILL);
        }
    }
}

fn required_path(name: &str) -> PathBuf {
    env::var_os(name)
        .map(PathBuf::from)
        .unwrap_or_else(|| panic!("{name} is required"))
}

fn required_string(name: &str) -> String {
    env::var(name).unwrap_or_else(|_| panic!("{name} is required"))
}

fn write_json(path: &Path, value: Value) {
    std::fs::write(
        path,
        serde_json::to_vec(&value).expect("serialize fault report"),
    )
    .unwrap_or_else(|error| panic!("write {}: {error}", path.display()));
}

fn json_i32(value: &Value, field: &str) -> i32 {
    i32::try_from(
        value[field]
            .as_i64()
            .unwrap_or_else(|| panic!("{field} is not an integer")),
    )
    .unwrap_or_else(|_| panic!("{field} exceeds i32"))
}

fn git<const N: usize>(root: &Path, arguments: [&str; N]) -> String {
    let output = Command::new("git")
        .arg("-C")
        .arg(root)
        .args(arguments)
        .output()
        .expect("run git fixture command");
    assert!(
        output.status.success(),
        "git fixture failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .expect("git fixture output")
        .trim()
        .to_owned()
}

fn unix_time_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}
