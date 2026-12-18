use std::sync::atomic::{AtomicBool, Ordering};

use athena_proto::runtime::endpoint::v1::{
    endpoint_gateway_service_client::EndpointGatewayServiceClient, endpoint_session_response,
};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;

use super::*;

struct RecoveryAuthority {
    endpoint_id: Uuid,
    pool_id: Uuid,
    backend_id: Uuid,
    expires: u64,
    cancellation: CancellationToken,
    heartbeats: mpsc::Sender<()>,
    applied: AtomicBool,
}

#[tonic::async_trait]
impl EndpointSessionAuthority for RecoveryAuthority {
    async fn authenticate(&self, token: &str) -> Result<AuthenticatedEndpoint, Status> {
        assert_eq!(token, "test");
        Ok(AuthenticatedEndpoint {
            compute_endpoint_id: self.endpoint_id,
            role: EndpointRole::Runner,
            credential_expires_unix_ms: self.expires,
        })
    }

    async fn adopt(
        &self,
        principal: &AuthenticatedEndpoint,
        hello: &Hello,
        transport_session_id: Uuid,
    ) -> Result<EndpointSessionIdentity, Status> {
        assert_eq!(
            hello.compute_endpoint_id,
            principal.compute_endpoint_id.to_string()
        );
        Ok(EndpointSessionIdentity {
            compute_endpoint_id: principal.compute_endpoint_id,
            compute_pool_id: self.pool_id,
            connection_generation: hello.connection_generation,
            transport_session_id,
            role: principal.role,
            cancellation: self.cancellation.clone(),
            credential_expires_unix_ms: principal.credential_expires_unix_ms,
            capabilities: hello.backend.clone().into_iter().collect(),
            worker_limit: None,
            backends: Vec::new(),
            telemetry: serde_json::json!({}),
        })
    }

    async fn verify(
        &self,
        identity: &EndpointSessionIdentity,
        fence: &SessionFence,
    ) -> Result<(), Status> {
        if self.cancellation.is_cancelled() {
            return Err(Status::aborted("session superseded"));
        }
        validate_session_fence(identity, fence)
    }

    async fn heartbeat(
        &self,
        identity: &EndpointSessionIdentity,
        heartbeat: &EndpointHeartbeat,
    ) -> Result<(), Status> {
        self.verify(
            identity,
            required_fence(heartbeat.fence.as_ref(), "heartbeat")?,
        )
        .await?;
        self.heartbeats.send(()).await.unwrap();
        Ok(())
    }

    async fn release(&self, _identity: &EndpointSessionIdentity) {}
}

#[tonic::async_trait]
impl EndpointDurableSink for RecoveryAuthority {
    async fn reconcile(
        &self,
        _identity: &EndpointSessionIdentity,
        snapshot: ReconcileSnapshot,
    ) -> Result<ReconcilePlan, Status> {
        Ok(ReconcilePlan {
            snapshot_id: snapshot.snapshot_id,
            reconciliation_id: Uuid::new_v4().to_string(),
            ..Default::default()
        })
    }

    async fn reconciliation_applied(
        &self,
        _identity: &EndpointSessionIdentity,
        _applied: ReconcileApplied,
    ) -> Result<(), Status> {
        self.applied.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn persist_command_accepted(
        &self,
        _: &EndpointSessionIdentity,
        _: CommandAccepted,
    ) -> Result<(), Status> {
        panic!("command acceptance crossed the activation barrier")
    }
    async fn persist_command_result(
        &self,
        _: &EndpointSessionIdentity,
        _: CommandResult,
    ) -> Result<DurableAckDisposition, Status> {
        panic!("command result crossed the activation barrier")
    }
    async fn persist_attempt_event(
        &self,
        _: &EndpointSessionIdentity,
        _: AttemptEvent,
    ) -> Result<DurableAckDisposition, Status> {
        panic!("attempt event crossed the activation barrier")
    }
    async fn claim_work(
        &self,
        _: &EndpointSessionIdentity,
        _: WorkClaim,
    ) -> Result<WorkAssignments, Status> {
        assert!(self.applied.load(Ordering::SeqCst));
        Ok(WorkAssignments::default())
    }
}

struct RecoverySession {
    gateway: EndpointGateway,
    authority: Arc<RecoveryAuthority>,
    requests: Option<mpsc::Sender<EndpointSessionRequest>>,
    responses: Streaming<EndpointSessionResponse>,
    heartbeats: mpsc::Receiver<()>,
    fence: SessionFence,
    reconciliation_id: String,
    server: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}

impl Drop for RecoverySession {
    fn drop(&mut self) {
        self.authority.cancellation.cancel();
        self.server.abort();
    }
}

impl RecoverySession {
    async fn connect(lease_ttl_seconds: u32, credential_lifetime_ms: u64) -> Self {
        let (heartbeat_tx, heartbeats) = mpsc::channel(16);
        let authority = Arc::new(RecoveryAuthority {
            endpoint_id: Uuid::new_v4(),
            pool_id: Uuid::new_v4(),
            backend_id: Uuid::new_v4(),
            expires: Utc::now().timestamp_millis() as u64 + credential_lifetime_ms,
            cancellation: CancellationToken::new(),
            heartbeats: heartbeat_tx,
            applied: AtomicBool::new(false),
        });
        let gateway = EndpointGateway::new(
            authority.clone(),
            authority.clone(),
            EndpointGatewayOptions {
                lease_ttl_seconds,
                heartbeat_interval_seconds: 1,
            },
            Default::default(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(endpoint_gateway_service(gateway.clone()))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let mut client = EndpointGatewayServiceClient::connect(format!("http://{address}"))
            .await
            .unwrap();
        let (requests, receiver) = mpsc::channel(16);
        requests
            .send(EndpointSessionRequest {
                body: Some(endpoint_session_request::Body::Hello(Hello {
                    compute_endpoint_id: authority.endpoint_id.to_string(),
                    connection_generation: 1,
                    machine_id: "recovery-test".into(),
                    backend: Some(BackendCapability {
                        compute_endpoint_backend_id: authority.backend_id.to_string(),
                        backend: athena_proto::execution::v1::ExecutionBackend::Process.into(),
                        ..Default::default()
                    }),
                    role: EndpointRole::Runner.into(),
                    protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
                    ..Default::default()
                })),
            })
            .await
            .unwrap();
        let mut request = Request::new(ReceiverStream::new(receiver));
        request
            .metadata_mut()
            .insert("authorization", "Bearer test".parse().unwrap());
        let mut responses = client.endpoint_session(request).await.unwrap().into_inner();
        let Some(endpoint_session_response::Body::HelloAck(ack)) =
            responses.message().await.unwrap().unwrap().body
        else {
            panic!("expected HelloAck");
        };
        let fence = SessionFence {
            compute_endpoint_id: authority.endpoint_id.to_string(),
            connection_generation: 1,
            transport_session_id: ack.transport_session_id,
        };
        requests
            .send(EndpointSessionRequest {
                body: Some(endpoint_session_request::Body::ReconcileSnapshot(
                    ReconcileSnapshot {
                        fence: Some(fence.clone()),
                        snapshot_id: Uuid::new_v4().to_string(),
                        ..Default::default()
                    },
                )),
            })
            .await
            .unwrap();
        let Some(endpoint_session_response::Body::ReconcilePlan(plan)) =
            responses.message().await.unwrap().unwrap().body
        else {
            panic!("expected ReconcilePlan");
        };
        Self {
            gateway,
            authority,
            requests: Some(requests),
            responses,
            heartbeats,
            fence,
            reconciliation_id: plan.reconciliation_id,
            server,
        }
    }

    async fn send(&self, body: endpoint_session_request::Body) {
        self.requests
            .as_ref()
            .unwrap()
            .send(EndpointSessionRequest { body: Some(body) })
            .await
            .unwrap();
    }

    async fn heartbeat(&mut self) {
        self.send(endpoint_session_request::Body::Heartbeat(
            EndpointHeartbeat {
                fence: Some(self.fence.clone()),
                ..Default::default()
            },
        ))
        .await;
        tokio::time::timeout(Duration::from_secs(2), self.heartbeats.recv())
            .await
            .unwrap()
            .unwrap();
    }

    async fn assert_rejected(&mut self, code: tonic::Code) {
        let error = tokio::time::timeout(Duration::from_secs(3), self.responses.message())
            .await
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code(), code, "{error}");
        assert!(!self.authority.applied.load(Ordering::SeqCst));
        assert!(self.gateway.active_connections().await.is_empty());
    }
}

#[tokio::test]
async fn recovery_heartbeats_outlive_handshake_timeout_without_activating_work() {
    let mut session = RecoverySession::connect(3, 60_000).await;
    let finish = tokio::time::Instant::now() + ENDPOINT_HANDSHAKE_TIMEOUT + Duration::from_secs(1);
    while tokio::time::Instant::now() < finish {
        session.heartbeat().await;
        assert!(!session.authority.applied.load(Ordering::SeqCst));
        assert!(session.gateway.active_connections().await.is_empty());
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    session
        .send(endpoint_session_request::Body::ReconcileApplied(
            ReconcileApplied {
                fence: Some(session.fence.clone()),
                reconciliation_id: session.reconciliation_id.clone(),
            },
        ))
        .await;
    let activated = tokio::time::timeout(Duration::from_secs(2), session.responses.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        activated.body,
        Some(endpoint_session_response::Body::ReconcileActivated(_))
    ));
    assert!(session.authority.applied.load(Ordering::SeqCst));
    assert_eq!(session.gateway.active_connections().await.len(), 1);
    assert_eq!(
        session.gateway.command_wake().take(),
        Some(athena_runtime_plane_service::state::DirtyBatch::Ids(vec![
            session.authority.endpoint_id
        ]))
    );
}

#[tokio::test]
async fn active_stream_coalesces_pool_hints_until_the_next_claim() {
    let mut session = RecoverySession::connect(60, 120_000).await;
    session
        .send(endpoint_session_request::Body::ReconcileApplied(
            ReconcileApplied {
                fence: Some(session.fence.clone()),
                reconciliation_id: session.reconciliation_id.clone(),
            },
        ))
        .await;
    assert!(matches!(
        session.responses.message().await.unwrap().unwrap().body,
        Some(endpoint_session_response::Body::ReconcileActivated(_))
    ));
    session.heartbeat().await;
    let work = session.gateway.inner.wakeups.pool_work.clone();
    work.mark(Uuid::new_v4());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), session.responses.message())
            .await
            .is_err()
    );
    work.mark(session.authority.pool_id);
    let next = tokio::time::timeout(Duration::from_secs(2), session.responses.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        next.body,
        Some(endpoint_session_response::Body::WorkAvailable(_))
    ));
    work.mark(session.authority.pool_id);
    work.mark(session.authority.pool_id);
    session
        .send(endpoint_session_request::Body::WorkClaim(WorkClaim {
            fence: Some(session.fence.clone()),
            compute_endpoint_backend_id: Some(session.authority.backend_id.to_string()),
            available_slots: 1,
            ..Default::default()
        }))
        .await;
    assert!(matches!(
        session.responses.message().await.unwrap().unwrap().body,
        Some(endpoint_session_response::Body::WorkAssignments(_))
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), session.responses.message())
            .await
            .is_err()
    );
    work.mark(session.authority.pool_id);
    let next = tokio::time::timeout(Duration::from_secs(2), session.responses.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(
        next.body,
        Some(endpoint_session_response::Body::WorkAvailable(_))
    ));
}

#[tokio::test]
async fn durable_commands_redeliver_on_their_deadline_and_stop_after_acceptance() {
    use athena_proto::runtime::endpoint::v1::{
        endpoint_command, EnsureMaterializationCommand, MaterializationFence,
    };
    use prost::Message;

    let Ok(url) = std::env::var("ATHENA_TEST_DATABASE_URL") else {
        println!("skipped: ATHENA_TEST_DATABASE_URL not set");
        return;
    };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .unwrap();
    let mut session = RecoverySession::connect(60, 120_000).await;
    let user = Uuid::new_v4();
    let lab = Uuid::new_v4();
    let compute_pool = session.authority.pool_id;
    let endpoint = session.authority.endpoint_id;
    let owner = Uuid::new_v4();
    crate::test_support::seed_user_with_personal_team(
        &pool,
        user,
        format!("outbox-{user}@example.test"),
    )
    .await;
    sqlx::query!(
        "INSERT INTO labs (id, creator_id, team_id, name, slug, default_branch) \
         SELECT $1, id, personal_team_id, 'Outbox wakeups', $2, 'main' FROM users WHERE id = $3",
        lab,
        format!("outbox-{lab}"),
        user,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_pools (id, lab_id, scope, owner_user_id, name, metadata) \
         VALUES ($1, $2, 'personal', $3, 'outbox', '{}'::jsonb)",
        compute_pool,
        lab,
        user,
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query!(
        "INSERT INTO compute_endpoints \
         (id, endpoint_instance_id, compute_pool_id, enrolled_by_user_id, kind, machine_id, launch_id, \
          name, status, telemetry_json, connection_owner_id, connection_generation, connection_lease_expires_at) \
         VALUES ($1, $1, $2, $3, 'runner', $4, $5, 'outbox', 'connected', '{}'::jsonb, $6, 1, now() + interval '10 minutes')",
        endpoint, compute_pool, user, format!("outbox-{endpoint}"), Uuid::new_v4(), owner,
    ).execute(&pool).await.unwrap();
    let id = Uuid::new_v4();
    let mut command = EndpointCommand {
        command_id: id.to_string(),
        target_connection_generation: 1,
        deadline_unix_ms: (Utc::now().timestamp_millis() + 60_000) as u64,
        payload: Some(endpoint_command::Payload::EnsureMaterialization(
            EnsureMaterializationCommand {
                materialization: Some(MaterializationFence {
                    workspace_id: Uuid::new_v4().to_string(),
                    authoring_context_id: Uuid::new_v4().to_string(),
                    context_materialization_binding_id: Uuid::new_v4().to_string(),
                    branch_name: "main".into(),
                }),
                commit_sha: "a".repeat(40),
                requested_path: None,
            },
        )),
        ..Default::default()
    };
    command.payload_digest = endpoint_command_payload_digest(&command).to_vec();
    sqlx::query!(
        "INSERT INTO compute_endpoint_outbound_commands \
         (id, compute_endpoint_id, target_connection_generation, payload_proto, payload_digest, expires_at) \
         VALUES ($1, $2, 1, $3, $4, now() + interval '1 minute')",
        id, endpoint, command.encode_to_vec(), command.payload_digest,
    ).execute(&pool).await.unwrap();

    let shutdown = CancellationToken::new();
    let dispatcher = tokio::spawn(crate::endpoint_command_journal::delivery::deliver_commands(
        pool.clone(),
        session.gateway.clone(),
        owner,
        shutdown.clone(),
    ));
    session
        .send(endpoint_session_request::Body::ReconcileApplied(
            ReconcileApplied {
                fence: Some(session.fence.clone()),
                reconciliation_id: session.reconciliation_id.clone(),
            },
        ))
        .await;
    let activated = session.responses.message().await.unwrap().unwrap();
    assert!(matches!(
        activated.body,
        Some(endpoint_session_response::Body::ReconcileActivated(_))
    ));
    for _ in 0..2 {
        let delivered = tokio::time::timeout(Duration::from_secs(3), session.responses.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let Some(endpoint_session_response::Body::Command(delivered)) = delivered.body else {
            panic!("expected durable command delivery");
        };
        assert_eq!(delivered, command);
    }
    sqlx::query!(
        "UPDATE compute_endpoint_outbound_commands SET accepted_at = now() WHERE id = $1",
        id
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(1_250), session.responses.message())
            .await
            .is_err()
    );
    shutdown.cancel();
    dispatcher.await.unwrap();
}

#[tokio::test]
async fn pending_recovery_rejects_application_traffic_and_stale_heartbeats() {
    for stale_heartbeat in [false, true] {
        let mut session = RecoverySession::connect(3, 60_000).await;
        session.heartbeat().await;
        let body = if stale_heartbeat {
            endpoint_session_request::Body::Heartbeat(EndpointHeartbeat {
                fence: Some(SessionFence {
                    connection_generation: 2,
                    ..session.fence.clone()
                }),
                ..Default::default()
            })
        } else {
            endpoint_session_request::Body::WorkClaim(WorkClaim {
                fence: Some(session.fence.clone()),
                available_slots: 1,
                ..Default::default()
            })
        };
        session.send(body).await;
        session
            .assert_rejected(if stale_heartbeat {
                tonic::Code::Aborted
            } else {
                tonic::Code::FailedPrecondition
            })
            .await;
    }
}

#[tokio::test]
async fn pending_recovery_obeys_lease_credentials_disconnect_and_supersession() {
    for mode in ["idle", "credentials", "disconnect", "superseded"] {
        let mut session =
            RecoverySession::connect(1, if mode == "credentials" { 300 } else { 60_000 }).await;
        session.heartbeat().await;
        let expected = match mode {
            "idle" => tonic::Code::DeadlineExceeded,
            "credentials" => {
                tokio::time::sleep(Duration::from_millis(100)).await;
                session.heartbeat().await;
                tonic::Code::Unauthenticated
            }
            "disconnect" => {
                session.requests.take();
                tonic::Code::Unavailable
            }
            "superseded" => {
                session.authority.cancellation.cancel();
                tonic::Code::Aborted
            }
            _ => unreachable!(),
        };
        session.assert_rejected(expected).await;
    }
}
