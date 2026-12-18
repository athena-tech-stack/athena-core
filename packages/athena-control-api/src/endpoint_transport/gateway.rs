use athena_proto::transport::CURRENT_ENDPOINT_PROTOCOL_REVISION;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use athena_core_control_service::store::authoring_context::{
    ApplyComputeEndpointHeartbeat, HeartbeatBindingApply, HeartbeatMaterializationApply,
};
use athena_core_control_service::store::compute_endpoints::{
    adopt_compute_endpoint_connection, get_compute_endpoint,
    list_compute_endpoint_connection_backends, record_compute_endpoint_backend_capabilities,
    ComputeEndpointBackendRegistration, ComputeEndpointBackendRow,
};
use athena_core_control_service::store::{ComputeEndpointConnectionTeardown, PgCoreControlStore};
use athena_proto::runtime::endpoint::v1::{
    command_result,
    endpoint_gateway_service_server::{
        EndpointGatewayService as EndpointGatewayServiceRpc, EndpointGatewayServiceServer,
    },
    endpoint_session_request, AttemptEvent, AttemptEventAck, BackendCapability, CommandAccepted,
    CommandAcceptedAck, CommandResult, CommandResultAck, DurableAckDisposition, EndpointCommand,
    EndpointHeartbeat, EndpointRole, EndpointSessionRequest, EndpointSessionResponse, Hello,
    HelloAck, ReconcileActivated, ReconcileApplied, ReconcilePlan, ReconcileSnapshot, SessionFence,
    WorkAssignments, WorkClaim,
};
use athena_proto::{endpoint_command_payload_digest, execution::v1::ExecutionBackend};
use athena_runtime_plane::{ComputeEndpointConnectionGeneration, EndpointRegistration};
use athena_runtime_plane_service::state::{LocalComputeEndpointConnection, RuntimePlaneState};
use chrono::{Duration as ChronoDuration, Utc};
use serde::Deserialize;
use tokio::sync::{mpsc, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use super::attempt_codec::runner_capabilities;
use super::error_projection::store_status_for as store_status;
use super::resource_validation::validate_resource_inventory;
pub(super) use super::session_io::credential_lifetime;
use super::session_io::{
    receive_with_timeout, response, send_response, ENDPOINT_HANDSHAKE_TIMEOUT,
};
use crate::auth::{authenticate_compute_endpoint_token, AuthConfig};

mod lease;
mod protocol;
#[cfg(test)]
mod recovery_tests;
pub(crate) use protocol::validate_command_result;
pub(super) use protocol::validate_role_capabilities;
use protocol::{
    canonical_backend_capabilities, parse_uuid, repository_heartbeat_binding, required_fence,
    validate_authoring_context_observation, validate_backend_capabilities,
    validate_endpoint_command, validate_reconcile_snapshot, validate_session_fence,
    verify_post_hello,
};
pub const ENDPOINT_GATEWAY_GRPC_SERVICE: &str = "athena.runtime.endpoint.v1.EndpointGatewayService";
pub const ENDPOINT_TOKEN_HEADER: &str = "authorization";
pub const ENDPOINT_SESSION_BUFFER: usize = 128;
const ENDPOINT_RUNTIME_LEASE_SECONDS: i64 = 60;
const ENDPOINT_HEARTBEAT_INTERVAL_SECONDS: u32 = 15;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthenticatedEndpoint {
    pub compute_endpoint_id: Uuid,
    pub role: EndpointRole,
    pub credential_expires_unix_ms: u64,
}

#[derive(Debug, Clone)]
pub struct EndpointSessionIdentity {
    pub compute_endpoint_id: Uuid,
    pub compute_pool_id: Uuid,
    pub connection_generation: u64,
    pub transport_session_id: Uuid,
    pub role: EndpointRole,
    pub cancellation: CancellationToken,
    pub(crate) credential_expires_unix_ms: u64,
    pub(crate) capabilities: Vec<BackendCapability>,
    pub(crate) worker_limit: Option<i32>,
    pub(crate) backends: Vec<ComputeEndpointBackendRegistration>,
    pub(crate) telemetry: serde_json::Value,
}

#[tonic::async_trait]
pub trait EndpointSessionAuthority: Send + Sync + 'static {
    async fn authenticate(&self, bearer_token: &str) -> Result<AuthenticatedEndpoint, Status>;

    async fn adopt(
        &self,
        principal: &AuthenticatedEndpoint,
        hello: &Hello,
        transport_session_id: Uuid,
    ) -> Result<EndpointSessionIdentity, Status>;

    async fn verify(
        &self,
        identity: &EndpointSessionIdentity,
        fence: &SessionFence,
    ) -> Result<(), Status>;

    async fn heartbeat(
        &self,
        identity: &EndpointSessionIdentity,
        heartbeat: &EndpointHeartbeat,
    ) -> Result<(), Status>;

    async fn release(&self, identity: &EndpointSessionIdentity);
}

#[tonic::async_trait]
pub trait EndpointDurableSink: Send + Sync + 'static {
    async fn release_supervisor(&self, _identity: &EndpointSessionIdentity) -> Result<(), Status> {
        Err(Status::unimplemented("supervisor release is unavailable"))
    }
    async fn reconcile(
        &self,
        identity: &EndpointSessionIdentity,
        snapshot: ReconcileSnapshot,
    ) -> Result<ReconcilePlan, Status>;

    async fn reconciliation_applied(
        &self,
        identity: &EndpointSessionIdentity,
        applied: ReconcileApplied,
    ) -> Result<(), Status>;

    async fn persist_command_accepted(
        &self,
        identity: &EndpointSessionIdentity,
        accepted: CommandAccepted,
    ) -> Result<(), Status>;

    async fn persist_command_result(
        &self,
        identity: &EndpointSessionIdentity,
        result: CommandResult,
    ) -> Result<DurableAckDisposition, Status>;

    async fn persist_attempt_event(
        &self,
        identity: &EndpointSessionIdentity,
        event: AttemptEvent,
    ) -> Result<DurableAckDisposition, Status>;

    async fn claim_work(
        &self,
        identity: &EndpointSessionIdentity,
        claim: WorkClaim,
    ) -> Result<WorkAssignments, Status>;
}

#[derive(Clone)]
pub struct PgEndpointSessionAuthority {
    store: PgCoreControlStore,
    runtime: RuntimePlaneState,
    waiters: super::EndpointResponseWaiters,
    auth: AuthConfig,
    platform_execution_images: crate::config::PlatformExecutionImages,
}

impl PgEndpointSessionAuthority {
    pub fn new(
        store: PgCoreControlStore,
        runtime: RuntimePlaneState,
        auth: AuthConfig,
        platform_execution_images: crate::config::PlatformExecutionImages,
        waiters: super::EndpointResponseWaiters,
    ) -> Self {
        Self {
            store,
            runtime,
            waiters,
            auth,
            platform_execution_images,
        }
    }

    fn current_local_session(&self, identity: &EndpointSessionIdentity) -> Result<(), Status> {
        let current = self
            .runtime
            .local_compute_endpoint_connections
            .get(identity.compute_endpoint_id)
            .map_err(|_| Status::internal("endpoint connection registry is poisoned"))?
            .ok_or_else(|| {
                Status::unavailable("endpoint transport session closed; reconnect and reconcile")
            })?;
        if current.transport_session_id != identity.transport_session_id
            || current.connection_generation.get() != identity.connection_generation
        {
            return Err(Status::aborted("endpoint transport session was replaced"));
        }
        Ok(())
    }

    async fn apply_heartbeat(
        &self,
        identity: &EndpointSessionIdentity,
        repositories: &[athena_proto::runtime::endpoint::v1::RepositoryObservation],
        authoring_contexts: &[athena_proto::runtime::endpoint::v1::AuthoringContextObservation],
        connection_changed: bool,
    ) -> Result<(), Status> {
        let generation = i64::try_from(identity.connection_generation)
            .map_err(|_| Status::failed_precondition("connection generation exceeds i64"))?;
        let bindings = repositories
            .iter()
            .map(repository_heartbeat_binding)
            .collect::<Result<Vec<_>, _>>()?;
        let materializations = authoring_contexts
            .iter()
            .map(materialization_heartbeat_observation)
            .collect::<Result<Vec<_>, _>>()?;
        let workspace_ids = heartbeat_workspace_ids(&bindings, &materializations);
        let outcome = {
            let _lifecycle = self
                .runtime
                .lock_compute_endpoint_lifecycle(identity.compute_endpoint_id)
                .await;
            self.current_local_session(identity)?;
            self.store
                .apply_compute_endpoint_status_heartbeat(ApplyComputeEndpointHeartbeat {
                    compute_endpoint_id: identity.compute_endpoint_id,
                    connection_owner_id: self.runtime.process_id,
                    connection_generation: generation,
                    connection_lease_expires_at: Utc::now()
                        + ChronoDuration::seconds(ENDPOINT_RUNTIME_LEASE_SECONDS),
                    telemetry: identity.telemetry.clone(),
                    worker_limit: identity.worker_limit,
                    backends: identity.backends.clone(),
                    bindings,
                    materializations,
                })
                .await
                .map_err(|error| store_status("apply_endpoint_heartbeat", error))?
        };
        for observation in authoring_contexts {
            if observation.confidence
                != athena_proto::runtime::endpoint::v1::ObservationConfidence::Exact as i32
            {
                continue;
            }
            let pin = materialization_heartbeat_observation(observation)?;
            // Accepted observations can invalidate discovery even without an inspector
            // catalog. The coordinator owns freshness checks and refresh claims.
            crate::discovery::schedule_discovery_refresh(
                crate::discovery::DiscoveryRefreshState {
                    store: self.store.clone(),
                    runtime: self.runtime.clone(),
                    waiters: self.waiters.clone(),
                },
                pin.authoring_context_id,
                identity.compute_endpoint_id,
            );
            let Some(catalog) = &observation.inspector_catalog else {
                continue;
            };
            let catalog = crate::discovery::typed_inspector_catalog(catalog.clone())
                .map_err(|error| Status::invalid_argument(error.failure.message))?;
            let changed = athena_core_control_service::store::inspector_projection::persist_inspector_catalog(
                self.store.pool(),
                athena_core_control_service::store::inspector_projection::InspectorProjectionWrite {
                    binding_id: pin.materialization_binding_id,
                    authoring_context_id: pin.authoring_context_id,
                    workspace_id: pin.workspace_id,
                    endpoint_id: identity.compute_endpoint_id,
                    generation,
                    branch_name: &pin.branch_name,
                    materialized_path: &pin.materialized_path,
                    catalog: &catalog,
                },
            ).await.map_err(|error| store_status("persist_inspector_catalog", error))?;
            if changed {
                crate::discovery::publish_authoring_context_projection_updated(
                    &self.store,
                    &self.runtime,
                    outcome.endpoint.lab_id,
                    pin.authoring_context_id,
                )
                .await;
            }
        }
        crate::workspace_notifications::publish_workspace_status_updates(
            &self.store,
            &self.runtime,
            outcome.endpoint.lab_id,
            if connection_changed {
                &workspace_ids
            } else {
                &outcome.changed_workspace_ids
            },
        )
        .await;
        Ok(())
    }
}

fn current_local_endpoint_transport(
    runtime: &RuntimePlaneState,
    identity: &EndpointSessionIdentity,
    connection_generation: ComputeEndpointConnectionGeneration,
) -> bool {
    runtime.local_compute_endpoint_connections.contains_exact(
        identity.compute_endpoint_id,
        identity.transport_session_id,
        connection_generation,
    )
}

/// Retire only the process-local transport whose durable disconnect was just
/// confirmed. The lifecycle coordinator keeps the current-session decision
/// stable between the preflight check and this cleanup.
fn retire_released_endpoint_transport(
    runtime: &RuntimePlaneState,
    identity: &EndpointSessionIdentity,
    connection_generation: ComputeEndpointConnectionGeneration,
    durable_disconnect_confirmed: bool,
) -> bool {
    let removed = runtime.local_compute_endpoint_connections.retire_exact(
        identity.compute_endpoint_id,
        identity.transport_session_id,
        connection_generation,
    );
    if !removed {
        return false;
    }
    if durable_disconnect_confirmed && identity.role == EndpointRole::Sync {
        let _ = runtime.endpoints.unregister_connection(
            identity.compute_endpoint_id,
            &connection_generation,
            Utc::now(),
        );
    }
    true
}

#[tonic::async_trait]
impl EndpointSessionAuthority for PgEndpointSessionAuthority {
    async fn authenticate(&self, bearer_token: &str) -> Result<AuthenticatedEndpoint, Status> {
        let principal = authenticate_compute_endpoint_token(&self.store, &self.auth, bearer_token)
            .await
            .map_err(|error| super::error_projection::application_status(error.into()))?;
        #[derive(Deserialize)]
        struct CredentialExpiry {
            exp: i64,
        }
        let expiry = self
            .auth
            .decode_token::<CredentialExpiry>(bearer_token)
            .map_err(|_| Status::unauthenticated("endpoint credential expiry is invalid"))?;
        let credential_expires_unix_ms = u64::try_from(expiry.exp)
            .map_err(|_| Status::unauthenticated("endpoint credential expiry is invalid"))?
            .saturating_mul(1_000);
        let role = match principal.endpoint_kind.as_str() {
            "daemon" => EndpointRole::Sync,
            "runner" => EndpointRole::Runner,
            _ => {
                return Err(Status::permission_denied(
                    "compute endpoint kind cannot open an endpoint session",
                ))
            }
        };
        Ok(AuthenticatedEndpoint {
            compute_endpoint_id: principal.endpoint_id,
            role,
            credential_expires_unix_ms,
        })
    }

    #[tracing::instrument(skip_all, fields(
        compute_endpoint_id = %principal.compute_endpoint_id,
        connection_generation = hello.connection_generation,
        %transport_session_id,
    ))]
    async fn adopt(
        &self,
        principal: &AuthenticatedEndpoint,
        hello: &Hello,
        transport_session_id: Uuid,
    ) -> Result<EndpointSessionIdentity, Status> {
        let endpoint_id = parse_uuid(&hello.compute_endpoint_id, "compute_endpoint_id")?;
        if endpoint_id != principal.compute_endpoint_id {
            return Err(Status::permission_denied(
                "Hello endpoint does not match its credential",
            ));
        }
        let role = EndpointRole::try_from(hello.role)
            .map_err(|_| Status::failed_precondition("Hello endpoint role is invalid"))?;
        if role != principal.role {
            return Err(Status::permission_denied(
                "Hello role does not match its credential",
            ));
        }
        validate_role_capabilities(
            role,
            hello,
            self.platform_execution_images.supports_kubernetes(),
        )?;

        let endpoint = get_compute_endpoint(self.store.pool(), endpoint_id)
            .await
            .map_err(|error| store_status("get_endpoint_for_adoption", error))?;
        if endpoint.machine_id != hello.machine_id {
            return Err(Status::failed_precondition(
                "Hello machine does not match durable endpoint identity",
            ));
        }
        let connection_generation = i64::try_from(hello.connection_generation)
            .map_err(|_| Status::failed_precondition("connection generation exceeds i64"))?;
        if endpoint.connection_generation != Some(connection_generation) {
            return Err(Status::aborted(
                "Hello connection generation was superseded",
            ));
        }
        let persisted_backends =
            list_compute_endpoint_connection_backends(self.store.pool(), &[endpoint_id])
                .await
                .map_err(|error| store_status("list_endpoint_backends_for_adoption", error))?;
        let backends = validate_backend_capabilities(hello, &persisted_backends)?;
        let capability_declarations = canonical_backend_capabilities(hello, &persisted_backends)?;
        let lease_expires_at = Utc::now() + ChronoDuration::seconds(ENDPOINT_RUNTIME_LEASE_SECONDS);
        let generation = ComputeEndpointConnectionGeneration::new(hello.connection_generation)
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        let cancellation = CancellationToken::new();
        let workspace_ids = if role == EndpointRole::Sync {
            Some(
                hello
                    .repositories
                    .iter()
                    .map(|repository| parse_uuid(&repository.workspace_id, "workspace_id"))
                    .collect::<Result<std::collections::BTreeSet<_>, _>>()?,
            )
        } else {
            None
        };
        {
            let _lifecycle = self
                .runtime
                .lock_compute_endpoint_lifecycle(endpoint_id)
                .await;
            adopt_compute_endpoint_connection(
                self.store.pool(),
                endpoint_id,
                connection_generation,
                self.runtime.process_id,
                lease_expires_at,
            )
            .await
            .map_err(|error| store_status("adopt_endpoint_connection", error))?;
            self.runtime
                .local_compute_endpoint_connections
                .adopt(
                    endpoint_id,
                    LocalComputeEndpointConnection {
                        connection_id: transport_session_id,
                        connection_generation: generation,
                        cancellation: cancellation.clone(),
                    },
                )
                .map_err(Status::internal)?;
            if let Some(workspace_ids) = workspace_ids {
                self.runtime
                    .endpoints
                    .register(
                        EndpointRegistration {
                            compute_endpoint_id: endpoint_id,
                            lab_id: endpoint.lab_id,
                            connection_generation: generation,
                            workspace_ids,
                        },
                        Utc::now(),
                    )
                    .map_err(|error| Status::failed_precondition(error.to_string()))?;
            }
        }

        let identity = EndpointSessionIdentity {
            compute_endpoint_id: endpoint_id,
            compute_pool_id: endpoint.compute_pool_id,
            connection_generation: hello.connection_generation,
            transport_session_id,
            role,
            cancellation,
            credential_expires_unix_ms: principal.credential_expires_unix_ms,
            capabilities: hello.backend.clone().into_iter().collect(),
            worker_limit: endpoint.worker_limit,
            backends,
            telemetry: endpoint.telemetry,
        };
        if let Err(status) = self
            .apply_heartbeat(
                &identity,
                &hello.repositories,
                &hello.authoring_contexts,
                true,
            )
            .await
        {
            self.release(&identity).await;
            return Err(status);
        }
        if let Err(error) = record_compute_endpoint_backend_capabilities(
            self.store.pool(),
            endpoint_id,
            connection_generation,
            &capability_declarations,
        )
        .await
        {
            self.release(&identity).await;
            return Err(store_status("record_endpoint_backend_capabilities", error));
        }
        Ok(identity)
    }

    async fn verify(
        &self,
        identity: &EndpointSessionIdentity,
        fence: &SessionFence,
    ) -> Result<(), Status> {
        validate_session_fence(identity, fence)?;
        self.current_local_session(identity)?;
        let endpoint = get_compute_endpoint(self.store.pool(), identity.compute_endpoint_id)
            .await
            .map_err(|error| store_status("get_endpoint_for_verification", error))?;
        athena_core_control_service::store::compute_endpoints::require_endpoint_use(
            self.store.pool(),
            self.store.authorization(),
            endpoint.id,
        )
        .await
        .map_err(|error| store_status("authorize_endpoint_use", error))?;
        lease::verify_durable_lease(
            &endpoint,
            identity.connection_generation,
            self.runtime.process_id,
            Utc::now(),
        )
    }

    async fn heartbeat(
        &self,
        identity: &EndpointSessionIdentity,
        heartbeat: &EndpointHeartbeat,
    ) -> Result<(), Status> {
        self.verify(
            identity,
            heartbeat
                .fence
                .as_ref()
                .ok_or_else(|| Status::invalid_argument("heartbeat requires its session fence"))?,
        )
        .await?;
        for observation in &heartbeat.authoring_contexts {
            validate_authoring_context_observation(observation)?;
        }
        self.apply_heartbeat(
            identity,
            &heartbeat.repositories,
            &heartbeat.authoring_contexts,
            false,
        )
        .await
    }

    async fn release(&self, identity: &EndpointSessionIdentity) {
        let Ok(connection_generation) = i64::try_from(identity.connection_generation) else {
            tracing::error!(
                compute_endpoint_id = %identity.compute_endpoint_id,
                connection_generation = identity.connection_generation,
                "endpoint transport release generation exceeds durable range"
            );
            return;
        };
        let Ok(runtime_generation) =
            ComputeEndpointConnectionGeneration::new(identity.connection_generation)
        else {
            tracing::error!(
                compute_endpoint_id = %identity.compute_endpoint_id,
                connection_generation = identity.connection_generation,
                "endpoint transport release generation is invalid"
            );
            return;
        };
        let outcome = {
            let _lifecycle = self
                .runtime
                .lock_compute_endpoint_lifecycle(identity.compute_endpoint_id)
                .await;
            let is_current =
                current_local_endpoint_transport(&self.runtime, identity, runtime_generation);
            if !is_current {
                return;
            }
            let outcome = match self
                .store
                .teardown_compute_endpoint_connection(ComputeEndpointConnectionTeardown {
                    compute_endpoint_id: identity.compute_endpoint_id,
                    connection_owner_id: self.runtime.process_id,
                    connection_generation,
                    disconnected_at: Utc::now(),
                })
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    tracing::warn!(
                        %error,
                        compute_endpoint_id = %identity.compute_endpoint_id,
                        connection_generation,
                        connection_owner_id = %self.runtime.process_id,
                        "endpoint transport release could not persist disconnect"
                    );
                    None
                }
            };
            retire_released_endpoint_transport(
                &self.runtime,
                identity,
                runtime_generation,
                outcome.is_some(),
            );
            outcome
        };
        if let Some(outcome) = outcome {
            crate::compute_lifecycle::publish_compute_endpoint_disconnect(
                &self.store,
                &self.runtime,
                &outcome,
            )
            .await;
        }
    }
}

#[derive(Debug, Clone)]
pub struct EndpointGatewayOptions {
    pub lease_ttl_seconds: u32,
    pub heartbeat_interval_seconds: u32,
}

impl Default for EndpointGatewayOptions {
    fn default() -> Self {
        Self {
            lease_ttl_seconds: ENDPOINT_RUNTIME_LEASE_SECONDS as u32,
            heartbeat_interval_seconds: ENDPOINT_HEARTBEAT_INTERVAL_SECONDS,
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EndpointIngressError {
    #[error("endpoint {0} has no active transport session")]
    NotConnected(Uuid),
    #[error("endpoint command target generation does not match the active session")]
    StaleGeneration,
    #[error("endpoint command is malformed: {0}")]
    InvalidCommand(String),
    #[error("endpoint outbound queue is full")]
    QueueFull,
    #[error("endpoint transport session is closed")]
    SessionClosed,
}

struct ConnectedEndpoint {
    generation: u64,
    transport_session_id: Uuid,
    control_tx: mpsc::Sender<Result<EndpointSessionResponse, Status>>,
    cancellation: CancellationToken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActiveEndpointConnection {
    pub compute_endpoint_id: Uuid,
    pub connection_generation: u64,
}

struct EndpointGatewayInner {
    authority: Arc<dyn EndpointSessionAuthority>,
    durable_sink: Arc<dyn EndpointDurableSink>,
    options: EndpointGatewayOptions,
    connections: RwLock<HashMap<Uuid, ConnectedEndpoint>>,
    wakeups: athena_runtime_plane_service::state::ControlWakeups,
}

#[derive(Clone)]
pub struct EndpointGateway {
    inner: Arc<EndpointGatewayInner>,
}

impl EndpointGateway {
    pub fn new(
        authority: Arc<dyn EndpointSessionAuthority>,
        durable_sink: Arc<dyn EndpointDurableSink>,
        options: EndpointGatewayOptions,
        wakeups: athena_runtime_plane_service::state::ControlWakeups,
    ) -> Self {
        Self {
            inner: Arc::new(EndpointGatewayInner {
                authority,
                durable_sink,
                options,
                connections: RwLock::new(HashMap::new()),
                wakeups,
            }),
        }
    }

    pub(crate) fn command_wake(&self) -> &athena_runtime_plane_service::state::DirtyWake {
        &self.inner.wakeups.endpoint_commands
    }

    pub async fn send_command(
        &self,
        compute_endpoint_id: Uuid,
        command: EndpointCommand,
    ) -> Result<(), EndpointIngressError> {
        // This method is delivery only. The caller must persist the command and
        // stable ID/digest before invoking it.
        validate_endpoint_command(&command)?;
        let connections = self.inner.connections.read().await;
        let connection = connections
            .get(&compute_endpoint_id)
            .ok_or(EndpointIngressError::NotConnected(compute_endpoint_id))?;
        if command.target_connection_generation != connection.generation {
            return Err(EndpointIngressError::StaleGeneration);
        }
        connection
            .control_tx
            .try_send(Ok(response(command)))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => EndpointIngressError::QueueFull,
                mpsc::error::TrySendError::Closed(_) => EndpointIngressError::SessionClosed,
            })
    }

    /// Snapshot the process-local streams that have completed durable
    /// reconciliation and may receive generation-targeted commands.
    ///
    /// PostgreSQL remains authoritative for ownership. This is only the local
    /// delivery index used by the outbox dispatcher on this API replica.
    pub async fn active_connections(&self) -> Vec<ActiveEndpointConnection> {
        self.inner
            .connections
            .read()
            .await
            .iter()
            .map(
                |(compute_endpoint_id, connection)| ActiveEndpointConnection {
                    compute_endpoint_id: *compute_endpoint_id,
                    connection_generation: connection.generation,
                },
            )
            .collect()
    }

    async fn activate(
        &self,
        identity: &EndpointSessionIdentity,
        control_tx: mpsc::Sender<Result<EndpointSessionResponse, Status>>,
        activated: ReconcileActivated,
    ) -> Result<(), Status> {
        let mut connections = self.inner.connections.write().await;
        if connections
            .get(&identity.compute_endpoint_id)
            .is_some_and(|connection| connection.generation > identity.connection_generation)
        {
            return Err(Status::aborted(
                "endpoint transport session was superseded before activation",
            ));
        }
        if identity.cancellation.is_cancelled() {
            drop(connections);
            return Err(
                lease::cancelled_session_status(self.inner.authority.as_ref(), identity).await,
            );
        }
        control_tx
            .try_send(Ok(response(activated)))
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => {
                    Status::resource_exhausted("endpoint activation response queue is full")
                }
                mpsc::error::TrySendError::Closed(_) => {
                    Status::unavailable("endpoint response stream closed before activation")
                }
            })?;
        if let Some(previous) = connections.insert(
            identity.compute_endpoint_id,
            ConnectedEndpoint {
                generation: identity.connection_generation,
                transport_session_id: identity.transport_session_id,
                control_tx,
                cancellation: identity.cancellation.clone(),
            },
        ) {
            previous.cancellation.cancel();
        }
        self.inner
            .wakeups
            .endpoint_commands
            .mark(identity.compute_endpoint_id);
        Ok(())
    }

    async fn unregister(&self, identity: &EndpointSessionIdentity) {
        let mut connections = self.inner.connections.write().await;
        let is_current = connections
            .get(&identity.compute_endpoint_id)
            .is_some_and(|connection| {
                connection.transport_session_id == identity.transport_session_id
            });
        if is_current {
            connections.remove(&identity.compute_endpoint_id);
        }
    }
}

#[tonic::async_trait]
impl EndpointGatewayServiceRpc for EndpointGateway {
    type EndpointSessionStream = ReceiverStream<Result<EndpointSessionResponse, Status>>;

    async fn endpoint_session(
        &self,
        request: Request<Streaming<EndpointSessionRequest>>,
    ) -> Result<Response<Self::EndpointSessionStream>, Status> {
        let bearer_token = bearer_token(request.metadata())?;
        let principal = self.inner.authority.authenticate(&bearer_token).await?;
        let inbound = request.into_inner();
        let (control_tx, control_rx) = mpsc::channel(ENDPOINT_SESSION_BUFFER);
        let gateway = self.clone();
        tokio::spawn(async move {
            gateway
                .run_endpoint_session(principal, inbound, control_tx)
                .await;
        });
        Ok(Response::new(ReceiverStream::new(control_rx)))
    }
}

impl EndpointGateway {
    async fn run_endpoint_session(
        &self,
        principal: AuthenticatedEndpoint,
        mut inbound: Streaming<EndpointSessionRequest>,
        control_tx: mpsc::Sender<Result<EndpointSessionResponse, Status>>,
    ) {
        let _active_session = crate::edge::middleware::metrics::active_endpoint_session();
        let result = self
            .run_endpoint_session_inner(&principal, &mut inbound, &control_tx)
            .await;
        if let Err(status) = result {
            let _ = tokio::time::timeout(ENDPOINT_HANDSHAKE_TIMEOUT, control_tx.send(Err(status)))
                .await;
        }
    }

    async fn run_endpoint_session_inner(
        &self,
        principal: &AuthenticatedEndpoint,
        inbound: &mut Streaming<EndpointSessionRequest>,
        control_tx: &mpsc::Sender<Result<EndpointSessionResponse, Status>>,
    ) -> Result<(), Status> {
        let first = receive_with_timeout(inbound, "Hello")
            .await
            .inspect_err(|status| log_handshake_failure(principal, status))?;
        let Some(endpoint_session_request::Body::Hello(hello)) = first.body else {
            let status = Status::failed_precondition("Hello must be the first endpoint frame");
            log_handshake_failure(principal, &status);
            return Err(status);
        };
        validate_hello(&hello).inspect_err(|status| log_handshake_failure(principal, status))?;
        let transport_session_id = Uuid::new_v4();
        let identity = self
            .inner
            .authority
            .adopt(principal, &hello, transport_session_id)
            .await
            .inspect_err(|status| log_handshake_failure(principal, status))?;

        let session_result = self
            .run_admitted_session(&identity, inbound, control_tx)
            .await;
        self.unregister(&identity).await;
        self.inner.authority.release(&identity).await;
        match &session_result {
            Ok(()) => tracing::info!(
                compute_endpoint_id = %identity.compute_endpoint_id,
                connection_generation = identity.connection_generation,
                transport_session_id = %identity.transport_session_id,
                "endpoint transport session closed"
            ),
            Err(status) => tracing::warn!(
                compute_endpoint_id = %identity.compute_endpoint_id,
                connection_generation = identity.connection_generation,
                transport_session_id = %identity.transport_session_id,
                grpc_code = ?status.code(),
                error = status.message(),
                "endpoint transport session closed with error"
            ),
        }
        session_result
    }

    #[tracing::instrument(skip_all, fields(
        compute_endpoint_id = %identity.compute_endpoint_id,
        connection_generation = identity.connection_generation,
        transport_session_id = %identity.transport_session_id,
    ))]
    async fn run_admitted_session(
        &self,
        identity: &EndpointSessionIdentity,
        inbound: &mut Streaming<EndpointSessionRequest>,
        control_tx: &mpsc::Sender<Result<EndpointSessionResponse, Status>>,
    ) -> Result<(), Status> {
        send_response(
            control_tx,
            HelloAck {
                transport_session_id: identity.transport_session_id.to_string(),
                protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION.into(),
                lease_ttl_seconds: self.inner.options.lease_ttl_seconds,
                heartbeat_interval_seconds: self.inner.options.heartbeat_interval_seconds,
                credential_expires_unix_ms: identity.credential_expires_unix_ms,
            },
        )
        .await?;

        let snapshot_frame = receive_with_timeout(inbound, "ReconcileSnapshot").await?;
        let Some(endpoint_session_request::Body::ReconcileSnapshot(snapshot)) = snapshot_frame.body
        else {
            return Err(Status::failed_precondition(
                "ReconcileSnapshot must follow HelloAck",
            ));
        };
        self.inner
            .authority
            .verify(
                identity,
                required_fence(snapshot.fence.as_ref(), "reconcile snapshot")?,
            )
            .await?;
        validate_reconcile_snapshot(&snapshot)?;
        let snapshot_id = snapshot.snapshot_id.clone();
        let plan = self
            .inner
            .durable_sink
            .reconcile(identity, snapshot)
            .await?;
        let reconciliation_id = parse_uuid(&plan.reconciliation_id, "reconciliation_id")?;
        if plan.snapshot_id != snapshot_id {
            return Err(Status::internal(
                "durable reconciliation returned a mismatched snapshot",
            ));
        }
        send_response(control_tx, plan).await?;

        // Physical recovery can take longer than a handshake. Fenced
        // heartbeats renew liveness while the activation barrier still keeps
        // commands and work claims out of this session.
        let credential_deadline =
            tokio::time::sleep(credential_lifetime(identity.credential_expires_unix_ms));
        tokio::pin!(credential_deadline);
        let applied = loop {
            let frame = tokio::select! {
                biased;
                _ = identity.cancellation.cancelled() => {
                    return Err(lease::cancelled_session_status(self.inner.authority.as_ref(), identity).await);
                }
                _ = &mut credential_deadline => {
                    return Err(Status::unauthenticated("endpoint credential expired"));
                }
                frame = tokio::time::timeout(
                    Duration::from_secs(u64::from(self.inner.options.lease_ttl_seconds)),
                    inbound.message(),
                ) => {
                    frame.map_err(|_| Status::deadline_exceeded("endpoint recovery heartbeat lease expired"))?
                        .map_err(|error| Status::unavailable(error.to_string()))?
                        .ok_or_else(|| Status::unavailable("endpoint disconnected during recovery"))?
                }
            };
            match frame.body {
                Some(endpoint_session_request::Body::Heartbeat(heartbeat)) => {
                    self.inner.authority.heartbeat(identity, &heartbeat).await?;
                }
                Some(endpoint_session_request::Body::ReconcileApplied(applied)) => break applied,
                _ => {
                    return Err(Status::failed_precondition(
                        "only Heartbeat or ReconcileApplied may follow ReconcilePlan",
                    ))
                }
            }
        };
        self.inner
            .authority
            .verify(
                identity,
                required_fence(applied.fence.as_ref(), "reconcile applied")?,
            )
            .await?;
        if parse_uuid(&applied.reconciliation_id, "reconciliation_id")? != reconciliation_id {
            return Err(Status::failed_precondition(
                "ReconcileApplied does not match the current reconciliation",
            ));
        }
        self.inner
            .durable_sink
            .reconciliation_applied(identity, applied)
            .await?;
        let activated_fence = SessionFence {
            compute_endpoint_id: identity.compute_endpoint_id.to_string(),
            connection_generation: identity.connection_generation,
            transport_session_id: identity.transport_session_id.to_string(),
        };
        // Durable reconciliation may race a newer Hello. Recheck the
        // authoritative lease before allowing local work to resume.
        self.inner
            .authority
            .verify(identity, &activated_fence)
            .await?;
        // Queue the activation ACK before exposing the connection to command
        // delivery. The registry write lock makes that ordering atomic with
        // respect to every local outbox sender.
        self.activate(
            identity,
            control_tx.clone(),
            ReconcileActivated {
                fence: Some(activated_fence),
                reconciliation_id: reconciliation_id.to_string(),
            },
        )
        .await?;
        tracing::info!(
            compute_endpoint_id = %identity.compute_endpoint_id,
            connection_generation = identity.connection_generation,
            transport_session_id = %identity.transport_session_id,
            "endpoint transport session active"
        );

        // Subscribe before accepting the initial capacity offer. Each active
        // execution lane receives at most one hint between claims.
        let work = self
            .inner
            .wakeups
            .pool_work
            .subscribe(if identity.capabilities.is_empty() {
                &[]
            } else {
                std::slice::from_ref(&identity.compute_pool_id)
            });
        let mut hint_outstanding = false;
        let heartbeat_deadline = tokio::time::sleep(Duration::from_secs(u64::from(
            self.inner.options.lease_ttl_seconds,
        )));
        let credential_deadline =
            tokio::time::sleep(credential_lifetime(identity.credential_expires_unix_ms));
        tokio::pin!(heartbeat_deadline);
        tokio::pin!(credential_deadline);
        loop {
            let frame = tokio::select! {
                _ = identity.cancellation.cancelled() => {
                    return Err(lease::cancelled_session_status(self.inner.authority.as_ref(), identity).await);
                }
                _ = work.wake.notified(), if !hint_outstanding => {
                    if work.wake.take().is_some() {
                        let hint = athena_proto::runtime::endpoint::v1::WorkAvailable {};
                        // A hint is expendable. Do not block lease handling
                        // behind a saturated stream. Periodic claims reconcile.
                        hint_outstanding = control_tx.try_send(Ok(response(hint))).is_ok();
                    }
                    continue;
                }
                _ = &mut heartbeat_deadline => {
                    return Err(Status::deadline_exceeded(
                        "endpoint heartbeat lease expired",
                    ));
                }
                _ = &mut credential_deadline => {
                    return Err(Status::unauthenticated(
                        "endpoint credential expired",
                    ));
                }
                frame = inbound.message() => {
                    frame.map_err(|error| Status::unavailable(error.to_string()))?
                }
            };
            let Some(frame) = frame else {
                return Ok(());
            };
            let Some(body) = frame.body else {
                return Err(Status::invalid_argument(
                    "endpoint session frame body is required",
                ));
            };
            match body {
                endpoint_session_request::Body::Heartbeat(heartbeat) => {
                    self.inner.authority.heartbeat(identity, &heartbeat).await?;
                    heartbeat_deadline.as_mut().reset(
                        tokio::time::Instant::now()
                            + Duration::from_secs(u64::from(self.inner.options.lease_ttl_seconds)),
                    );
                }
                endpoint_session_request::Body::CommandAccepted(accepted) => {
                    verify_post_hello(
                        self.inner.authority.as_ref(),
                        identity,
                        accepted.fence.as_ref(),
                        "command accepted",
                    )
                    .await?;
                    parse_uuid(&accepted.command_id, "command_id")?;
                    if accepted.payload_digest.len() != 32 {
                        return Err(Status::invalid_argument(
                            "CommandAccepted payload_digest must be a SHA-256 digest",
                        ));
                    }
                    let command_id = accepted.command_id.clone();
                    self.inner
                        .durable_sink
                        .persist_command_accepted(identity, accepted)
                        .await?;
                    send_response(control_tx, CommandAcceptedAck { command_id }).await?;
                }
                endpoint_session_request::Body::CommandResult(result) => {
                    verify_post_hello(
                        self.inner.authority.as_ref(),
                        identity,
                        result.fence.as_ref(),
                        "command result",
                    )
                    .await?;
                    parse_uuid(&result.command_id, "command_id")?;
                    parse_uuid(&result.result_id, "result_id")?;
                    validate_command_result(&result)?;
                    let command_id = result.command_id.clone();
                    let result_id = result.result_id.clone();
                    let disposition = self
                        .inner
                        .durable_sink
                        .persist_command_result(identity, result)
                        .await?;
                    send_response(
                        control_tx,
                        CommandResultAck {
                            command_id,
                            result_id,
                            disposition: disposition.into(),
                        },
                    )
                    .await?;
                }
                endpoint_session_request::Body::AttemptEvent(event) => {
                    verify_post_hello(
                        self.inner.authority.as_ref(),
                        identity,
                        event.fence.as_ref(),
                        "attempt event",
                    )
                    .await?;
                    parse_uuid(&event.event_id, "event_id")?;
                    let attempt = event.attempt.as_ref().ok_or_else(|| {
                        Status::invalid_argument(
                            "AttemptEvent requires its attempt fence and event",
                        )
                    })?;
                    if event.event.is_none() {
                        return Err(Status::invalid_argument(
                            "AttemptEvent requires its attempt fence and event",
                        ));
                    }
                    parse_uuid(&attempt.execution_attempt_id, "execution_attempt_id")?;
                    parse_uuid(&attempt.dispatch_id, "dispatch_id")?;
                    parse_uuid(
                        &attempt.compute_endpoint_backend_id,
                        "compute_endpoint_backend_id",
                    )?;
                    let supervisor_resource_report = matches!(&event.event,
                        Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::KubernetesResourceCleaned(_)))
                        || matches!(&event.event, Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::ResourceCreated(report))
                            if matches!(report.resource, Some(athena_proto::runtime::endpoint::v1::attempt_resource_created::Resource::Kubernetes(_))));
                    if attempt.dispatch_token.trim().is_empty() && !supervisor_resource_report {
                        return Err(Status::invalid_argument(
                            "AttemptEvent dispatch_token is required",
                        ));
                    }
                    let event_id = event.event_id.clone();
                    let disposition = self
                        .inner
                        .durable_sink
                        .persist_attempt_event(identity, event)
                        .await?;
                    send_response(
                        control_tx,
                        AttemptEventAck {
                            event_id,
                            disposition: disposition.into(),
                        },
                    )
                    .await?;
                }
                endpoint_session_request::Body::WorkClaim(claim) => {
                    verify_post_hello(
                        self.inner.authority.as_ref(),
                        identity,
                        claim.fence.as_ref(),
                        "work claim",
                    )
                    .await?;
                    validate_work_claim(identity, &claim)?;
                    // This claim reads all work committed before it starts.
                    // Keep notifications arriving during the read for the next offer.
                    work.wake.take();
                    hint_outstanding = false;
                    let assignments = self.inner.durable_sink.claim_work(identity, claim).await?;
                    send_response(control_tx, assignments).await?;
                }
                endpoint_session_request::Body::SupervisorRelease(release) => {
                    verify_post_hello(
                        self.inner.authority.as_ref(),
                        identity,
                        release.fence.as_ref(),
                        "supervisor release",
                    )
                    .await?;
                    self.inner.durable_sink.release_supervisor(identity).await?;
                    send_response(
                        control_tx,
                        athena_proto::runtime::endpoint::v1::SupervisorReleased {},
                    )
                    .await?;
                    return Ok(());
                }
                endpoint_session_request::Body::Hello(_)
                | endpoint_session_request::Body::ReconcileSnapshot(_)
                | endpoint_session_request::Body::ReconcileApplied(_) => {
                    return Err(Status::failed_precondition(
                        "endpoint handshake frames cannot be repeated",
                    ));
                }
            }
        }
    }
}

fn log_handshake_failure(principal: &AuthenticatedEndpoint, status: &Status) {
    tracing::warn!(
        compute_endpoint_id = %principal.compute_endpoint_id,
        grpc_code = ?status.code(),
        error = status.message(),
        "endpoint transport handshake failed"
    );
}

fn validate_work_claim(
    identity: &EndpointSessionIdentity,
    claim: &WorkClaim,
) -> Result<(), Status> {
    if claim.available_slots == 0
        && claim.lease_renewals.is_empty()
        && !identity.capabilities.iter().any(|capability| {
            capability.backend == athena_proto::execution::v1::ExecutionBackend::Kubernetes as i32
        })
    {
        return Err(Status::invalid_argument(
            "WorkClaim must offer capacity or renew active leases",
        ));
    }
    let enrolled = identity
        .capabilities
        .iter()
        .map(|capability| capability.compute_endpoint_backend_id.as_str())
        .collect::<std::collections::BTreeSet<_>>();
    if let Some(backend_id) = claim.compute_endpoint_backend_id.as_deref() {
        parse_uuid(backend_id, "compute_endpoint_backend_id")?;
        if !enrolled.contains(backend_id) {
            return Err(Status::permission_denied(
                "WorkClaim references a backend outside this endpoint session",
            ));
        }
    } else if claim.available_slots > 0 {
        return Err(Status::invalid_argument(
            "WorkClaim with capacity requires a backend",
        ));
    }
    let mut renewals = std::collections::BTreeSet::new();
    for renewal in &claim.lease_renewals {
        parse_uuid(&renewal.execution_attempt_id, "execution_attempt_id")?;
        parse_uuid(&renewal.dispatch_id, "dispatch_id")?;
        if !renewals.insert((
            renewal.execution_attempt_id.as_str(),
            renewal.dispatch_id.as_str(),
        )) {
            return Err(Status::invalid_argument(
                "WorkClaim contains a duplicate lease renewal",
            ));
        }
    }
    Ok(())
}

pub fn endpoint_gateway_service(
    gateway: EndpointGateway,
) -> EndpointGatewayServiceServer<EndpointGateway> {
    EndpointGatewayServiceServer::new(gateway)
        .max_decoding_message_size(athena_proto::transport::ENDPOINT_GATEWAY_MAX_MESSAGE_BYTES)
        .max_encoding_message_size(athena_proto::transport::ENDPOINT_GATEWAY_MAX_MESSAGE_BYTES)
}

fn bearer_token(metadata: &MetadataMap) -> Result<String, Status> {
    let raw = metadata
        .get(ENDPOINT_TOKEN_HEADER)
        .ok_or_else(|| Status::unauthenticated("endpoint bearer token is required"))?
        .to_str()
        .map_err(|_| Status::unauthenticated("endpoint bearer token is invalid"))?;
    let token = raw
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Status::unauthenticated("endpoint bearer token is invalid"))?;
    Ok(token.to_owned())
}

pub(super) use protocol::{
    heartbeat_workspace_ids, materialization_heartbeat_observation, validate_hello,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn identity(
        compute_endpoint_id: Uuid,
        transport_session_id: Uuid,
        connection_generation: u64,
    ) -> EndpointSessionIdentity {
        EndpointSessionIdentity {
            compute_endpoint_id,
            compute_pool_id: Uuid::new_v4(),
            connection_generation,
            transport_session_id,
            role: EndpointRole::Sync,
            cancellation: CancellationToken::new(),
            credential_expires_unix_ms: u64::MAX,
            capabilities: Vec::new(),
            worker_limit: None,
            backends: Vec::new(),
            telemetry: serde_json::json!({}),
        }
    }

    fn register_transport(runtime: &RuntimePlaneState, identity: &EndpointSessionIdentity) {
        let generation = ComputeEndpointConnectionGeneration::new(identity.connection_generation)
            .expect("connection generation");
        runtime
            .local_compute_endpoint_connections
            .adopt(
                identity.compute_endpoint_id,
                LocalComputeEndpointConnection {
                    connection_id: identity.transport_session_id,
                    connection_generation: generation,
                    cancellation: identity.cancellation.clone(),
                },
            )
            .unwrap();
        runtime
            .endpoints
            .register(
                EndpointRegistration {
                    compute_endpoint_id: identity.compute_endpoint_id,
                    lab_id: Uuid::new_v4(),
                    connection_generation: generation,
                    workspace_ids: BTreeSet::from([Uuid::new_v4()]),
                },
                Utc::now(),
            )
            .expect("register endpoint transport");
    }

    #[test]
    fn confirmed_disconnect_immediately_retires_the_released_transport() {
        let runtime = RuntimePlaneState::default();
        let identity = identity(Uuid::new_v4(), Uuid::new_v4(), 7);
        let generation = ComputeEndpointConnectionGeneration::new(7).unwrap();
        register_transport(&runtime, &identity);

        assert!(retire_released_endpoint_transport(
            &runtime, &identity, generation, true,
        ));
        assert!(!runtime
            .local_compute_endpoint_connections
            .get(identity.compute_endpoint_id)
            .unwrap()
            .is_some());
        assert!(runtime
            .endpoints
            .snapshot()
            .expect("endpoint registry")
            .connection_generation(identity.compute_endpoint_id)
            .is_none());
    }

    #[test]
    fn released_transport_cannot_retire_its_same_generation_replacement() {
        let runtime = RuntimePlaneState::default();
        let endpoint_id = Uuid::new_v4();
        let released = identity(endpoint_id, Uuid::new_v4(), 7);
        let replacement = identity(endpoint_id, Uuid::new_v4(), 7);
        let generation = ComputeEndpointConnectionGeneration::new(7).unwrap();
        register_transport(&runtime, &replacement);

        assert!(!retire_released_endpoint_transport(
            &runtime, &released, generation, true,
        ));
        let current = runtime
            .local_compute_endpoint_connections
            .get(endpoint_id)
            .unwrap()
            .expect("replacement transport remains registered");
        assert_eq!(
            current.transport_session_id,
            replacement.transport_session_id
        );
        assert_eq!(current.connection_generation, generation);
        assert_eq!(
            runtime
                .endpoints
                .snapshot()
                .expect("endpoint registry")
                .connection_generation(endpoint_id),
            Some(&generation)
        );
    }

    fn authority(runtime: RuntimePlaneState) -> PgEndpointSessionAuthority {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgresql://unused:unused@127.0.0.1:1/unused")
            .unwrap();
        PgEndpointSessionAuthority::new(
            PgCoreControlStore::new(pool),
            runtime,
            AuthConfig::default(),
            crate::config::PlatformExecutionImages::default(),
            super::super::new_response_waiters(),
        )
    }

    #[tokio::test]
    async fn maintenance_expiry_requests_reconnect_after_cancelling_the_transport() {
        let runtime = RuntimePlaneState::default();
        let identity = identity(Uuid::new_v4(), Uuid::new_v4(), 7);
        register_transport(&runtime, &identity);
        let before = runtime
            .local_compute_endpoint_connections
            .get(identity.compute_endpoint_id)
            .unwrap();
        assert!(runtime.local_compute_endpoint_connections.retire_expired(
            identity.compute_endpoint_id,
            before,
            ComputeEndpointConnectionGeneration::new(7).unwrap(),
        ));
        assert!(identity.cancellation.is_cancelled());
        let status = lease::cancelled_session_status(&authority(runtime), &identity).await;
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    #[tokio::test]
    async fn replacement_cancellation_still_fences_the_old_transport() {
        for generation in [7, 8] {
            let runtime = RuntimePlaneState::default();
            let endpoint_id = Uuid::new_v4();
            let original = identity(endpoint_id, Uuid::new_v4(), 7);
            let replacement = identity(endpoint_id, Uuid::new_v4(), generation);
            register_transport(&runtime, &original);
            runtime
                .local_compute_endpoint_connections
                .adopt(
                    endpoint_id,
                    LocalComputeEndpointConnection {
                        connection_id: replacement.transport_session_id,
                        connection_generation: ComputeEndpointConnectionGeneration::new(generation)
                            .unwrap(),
                        cancellation: replacement.cancellation.clone(),
                    },
                )
                .unwrap();
            assert!(original.cancellation.is_cancelled());
            assert!(!replacement.cancellation.is_cancelled());
            let status = lease::cancelled_session_status(&authority(runtime), &original).await;
            assert_eq!(status.code(), tonic::Code::Aborted);
        }
    }
}
