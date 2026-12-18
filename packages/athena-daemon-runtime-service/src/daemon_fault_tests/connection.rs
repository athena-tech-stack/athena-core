use super::*;
use crate::{
    endpoint_runtime::EndpointRuntimeError,
    endpoint_transport::{connect_endpoint_session, EndpointTransportError},
};
use tokio::{io::AsyncReadExt, sync::Notify, task::JoinHandle};

#[derive(Clone, Copy, Debug)]
enum StallAt {
    Tls,
    ResponseHeaders,
    HelloAck,
    ReconcilePlan,
    Activation,
    Renewal,
    ClosureStall,
}

#[derive(Clone)]
struct StalledGateway {
    stage: StallAt,
    reached: Arc<Notify>,
}

#[tonic::async_trait]
impl EndpointGatewayService for StalledGateway {
    type EndpointSessionStream = ReceiverStream<Result<EndpointSessionResponse, Status>>;

    async fn endpoint_session(
        &self,
        request: Request<Streaming<EndpointSessionRequest>>,
    ) -> Result<Response<Self::EndpointSessionStream>, Status> {
        if matches!(self.stage, StallAt::ResponseHeaders) {
            self.reached.notify_one();
            return pending().await;
        }
        let stage = self.stage;
        let reached = self.reached.clone();
        let mut inbound = request.into_inner();
        let (outbound, receiver) = mpsc::channel(4);
        tokio::spawn(async move {
            if matches!(stage, StallAt::HelloAck) {
                reached.notify_one();
                outbound.closed().await;
                return;
            }
            let endpoint_session_request::Body::Hello(hello) =
                next_request(&mut inbound).await.unwrap()
            else {
                panic!("expected Hello");
            };
            let fence = SessionFence {
                compute_endpoint_id: hello.compute_endpoint_id,
                connection_generation: hello.connection_generation,
                transport_session_id: Uuid::new_v4().to_string(),
            };
            send_response(
                &outbound,
                endpoint_session_response::Body::HelloAck(HelloAck {
                    transport_session_id: fence.transport_session_id.clone(),
                    protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
                    lease_ttl_seconds: 60,
                    heartbeat_interval_seconds: 20,
                    credential_expires_unix_ms: unix_time_millis()
                        + if matches!(stage, StallAt::Renewal | StallAt::ClosureStall) {
                            // Leave time to activate before entering the
                            // 60-second renewal margin, also checked in recovery.
                            61_000
                        } else {
                            3_600_000
                        },
                }),
            )
            .await
            .unwrap();
            let endpoint_session_request::Body::ReconcileSnapshot(snapshot) =
                next_request(&mut inbound).await.unwrap()
            else {
                panic!("expected ReconcileSnapshot");
            };
            if matches!(stage, StallAt::ReconcilePlan) {
                reached.notify_one();
                outbound.closed().await;
                return;
            }
            let reconciliation_id = Uuid::new_v4().to_string();
            send_response(
                &outbound,
                endpoint_session_response::Body::ReconcilePlan(ReconcilePlan {
                    reconciliation_id: reconciliation_id.clone(),
                    snapshot_id: snapshot.snapshot_id,
                    ..Default::default()
                }),
            )
            .await
            .unwrap();
            assert!(matches!(
                next_request(&mut inbound).await.unwrap(),
                endpoint_session_request::Body::ReconcileApplied(_)
            ));
            if matches!(stage, StallAt::Renewal | StallAt::ClosureStall) {
                send_response(
                    &outbound,
                    endpoint_session_response::Body::ReconcileActivated(ReconcileActivated {
                        fence: Some(fence),
                        reconciliation_id,
                    }),
                )
                .await
                .unwrap();
                while inbound
                    .message()
                    .await
                    .expect("renewal must send EOF, not reset the stream")
                    .is_some()
                {}
                reached.notify_one();
                if matches!(stage, StallAt::ClosureStall) {
                    outbound.closed().await;
                }
            } else {
                reached.notify_one();
                outbound.closed().await;
            }
        });
        Ok(Response::new(ReceiverStream::new(receiver)))
    }
}

async fn stalled_connection(
    stage: StallAt,
) -> (EndpointConnectRequest, Arc<Notify>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let reached = Arc::new(Notify::new());
    let signal = reached.clone();
    let tls = matches!(stage, StallAt::Tls);
    let server = tokio::spawn(async move {
        if tls {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = [0; 4096];
            let count = socket.read(&mut bytes).await.unwrap();
            assert!(
                count > 0,
                "client must begin TLS before we inject the stall"
            );
            signal.notify_one();
            // Keep TCP open and consume input, but never answer the TLS handshake.
            while socket.read(&mut bytes).await.unwrap() != 0 {}
        } else {
            Server::builder()
                .add_service(EndpointGatewayServiceServer::new(StalledGateway {
                    stage,
                    reached: signal,
                }))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        }
    });
    let request = EndpointConnectRequest {
        gateway_uri: format!("{}://{address}", if tls { "https" } else { "http" }),
        access_token: "test-token".into(),
        hello: Hello {
            compute_endpoint_id: Uuid::new_v4().to_string(),
            machine_id: "test-machine".into(),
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
    };
    (request, reached, server)
}

#[tokio::test]
async fn stalled_tls_handshake_times_out() {
    assert_connection_timeout(StallAt::Tls, 15, "TCP/TLS connection").await;
}

#[tokio::test]
async fn stalled_response_headers_time_out() {
    assert_connection_timeout(
        StallAt::ResponseHeaders,
        30,
        "EndpointSession response headers",
    )
    .await;
}

async fn assert_connection_timeout(stage: StallAt, seconds: u64, expected: &str) {
    let (request, reached, server) = stalled_connection(stage).await;
    let connection = connect_endpoint_session(request);
    tokio::pin!(connection);
    tokio::select! {
        _ = reached.notified() => {},
        result = &mut connection => panic!("connection ended before {stage:?}: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("never reached {stage:?}"),
    }
    // Start virtual time only after real socket I/O reaches the intended stall.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(seconds)).await;
    let error = tokio::time::timeout(Duration::from_secs(1), connection)
        .await
        .expect("connection setup must have its own deadline")
        .unwrap_err();
    assert!(
        matches!(error, EndpointTransportError::HandshakeTimeout(stage) if stage == expected),
        "unexpected error: {error:?}",
    );
    server.abort();
}

#[tokio::test]
async fn shutdown_interrupts_every_connection_handshake_wait() {
    for stage in [
        StallAt::Tls,
        StallAt::ResponseHeaders,
        StallAt::HelloAck,
        StallAt::ReconcilePlan,
        StallAt::Activation,
    ] {
        let (request, reached, server) = stalled_connection(stage).await;
        let directory = tempfile::tempdir().unwrap();
        let journal = EndpointJournal::open(directory.path()).unwrap();
        let application = Arc::new(FaultRuntimeApplication::default());
        let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
        let mut runtime = EndpointRuntime::new(journal, application, terminal_rx);
        let config = EndpointRuntimeConfig::with_defaults(
            request,
            Uuid::new_v4(),
            JournalEndpointRole::Sync,
        );
        let shutdown = CancellationToken::new();
        let session = runtime.run_session(config, shutdown.clone());
        tokio::pin!(session);
        tokio::select! {
            _ = reached.notified() => {},
            result = &mut session => panic!("session ended before {stage:?}: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(5)) => panic!("never reached {stage:?}"),
        }
        shutdown.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), session)
            .await
            .expect("shutdown must interrupt the network wait immediately");
        assert!(matches!(
            result,
            Err(EndpointRuntimeError::ShutdownRequested)
        ));
        server.abort();
    }
}

#[tokio::test]
async fn credential_renewal_closes_orderly_without_draining_application() {
    for stage in [StallAt::Renewal, StallAt::ClosureStall] {
        let (request, eof, server) = stalled_connection(stage).await;
        let directory = tempfile::tempdir().unwrap();
        let journal = EndpointJournal::open(directory.path()).unwrap();
        let application = Arc::new(FaultRuntimeApplication::default());
        let (_terminal_tx, terminal_rx) = tokio::sync::watch::channel(Ok(()));
        let mut runtime = EndpointRuntime::new(journal, application.clone(), terminal_rx);
        let config = EndpointRuntimeConfig::with_defaults(
            request,
            Uuid::new_v4(),
            JournalEndpointRole::Sync,
        );
        let result = tokio::time::timeout(
            Duration::from_secs(8),
            runtime.run_session(config, CancellationToken::new()),
        )
        .await
        .unwrap();
        assert!(matches!(
            result,
            Err(EndpointRuntimeError::CredentialRefreshRequired { .. })
        ));
        tokio::time::timeout(Duration::from_secs(1), eof.notified())
            .await
            .expect("gateway must observe orderly EOF");
        assert_eq!(
            application.drains.load(Ordering::SeqCst),
            0,
            "renewal must preserve application work"
        );
        server.abort();
    }
}
