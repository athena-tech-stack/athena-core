//! Typed, outbound endpoint transport for the Rust daemon.
//!
//! This module owns one transport session only. Credential refresh, reconnect
//! backoff, and deciding when to advance the durable connection generation stay
//! with the endpoint lifecycle coordinator.

use athena_proto::transport::CURRENT_ENDPOINT_PROTOCOL_REVISION;
use std::{collections::HashMap, sync::Mutex, time::Duration};

use athena_proto::runtime::endpoint::v1::{
    endpoint_gateway_service_client::EndpointGatewayServiceClient, endpoint_session_request,
    endpoint_session_response, ActiveAttempt, AttemptEvent, CommandAccepted, CommandResult,
    EndpointCommand, EndpointSessionRequest, EndpointSessionResponse, Hello, HelloAck,
    LocalCommandState, ReconcileActivated, ReconcileApplied, ReconcilePlan, ReconcileSnapshot,
    SessionFence, WorkClaim,
};
use athena_proto::{
    endpoint_command_payload_digest, transport::ENDPOINT_GATEWAY_MAX_MESSAGE_BYTES,
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{metadata::MetadataValue, transport::Endpoint, Request, Status, Streaming};
use uuid::Uuid;

const OUTBOUND_BUFFER_CAPACITY: usize = 128;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
const SHA256_BYTES: usize = 32;
const TONIC_H2_ERROR_PREFIX: &str = "h2 protocol error:";

#[derive(Debug, thiserror::Error)]
pub enum EndpointTransportError {
    #[error("invalid endpoint transport request: {0}")]
    InvalidRequest(String),
    #[error("endpoint gateway connection failed: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error("endpoint gateway returned an RPC error: {0}")]
    Rpc(#[from] tonic::Status),
    #[error("endpoint gateway transport stream failed: {0}")]
    Stream(Status),
    #[error("endpoint transport handshake timed out while waiting for {0}")]
    HandshakeTimeout(&'static str),
    #[error("endpoint transport protocol violation: {0}")]
    Protocol(String),
    #[error("endpoint transport is still reconciling")]
    ReconciliationPending,
    #[error("endpoint transport is already active")]
    AlreadyActive,
    #[error("endpoint outbound queue is full")]
    Backpressure,
    #[error("endpoint outbound stream is closed")]
    OutboundClosed,
    #[error("endpoint gateway closed the stream")]
    InboundClosed,
}

/// Endpoint-local effects offered to the server for authoritative recovery.
///
/// The snapshot identifier and all stable IDs come from the durable endpoint
/// journal. Constructing fresh IDs on reconnect would defeat replay.
#[derive(Debug, Clone)]
pub struct EndpointRecoveryState {
    pub snapshot_id: String,
    pub active_attempts: Vec<ActiveAttempt>,
    pub commands: Vec<LocalCommandState>,
    pub unacked_attempt_event_ids: Vec<String>,
}

/// Inputs for one connection attempt. The access token is sent only as gRPC
/// metadata and is intentionally omitted from `Debug`.
#[derive(Clone)]
pub struct EndpointConnectRequest {
    pub gateway_uri: String,
    pub access_token: String,
    pub hello: Hello,
    pub recovery: EndpointRecoveryState,
}

impl std::fmt::Debug for EndpointConnectRequest {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EndpointConnectRequest")
            .field("gateway_uri", &self.gateway_uri)
            .field("access_token", &"<redacted>")
            .field("hello", &self.hello)
            .field("recovery", &self.recovery)
            .finish()
    }
}

/// One admitted stream. A newly returned handle is deliberately not active:
/// the caller must apply `reconciliation_plan()` to the local journal and
/// resources, then call `activate_after_reconciliation`.
///
/// This two-step API prevents the client library from claiming cleanup or
/// replay happened before the lifecycle owner actually performed it.
pub struct EndpointSessionHandle {
    fence: SessionFence,
    hello_ack: HelloAck,
    reconciliation_plan: ReconcilePlan,
    reconciliation_pending: bool,
    command_digests: Mutex<HashMap<String, Vec<u8>>>,
    outbound: mpsc::Sender<EndpointSessionRequest>,
    inbound: Streaming<EndpointSessionResponse>,
}

impl std::fmt::Debug for EndpointSessionHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EndpointSessionHandle")
            .field("fence", &self.fence)
            .field("hello_ack", &self.hello_ack)
            .field("reconciliation_plan", &self.reconciliation_plan)
            .field("reconciliation_pending", &self.reconciliation_pending)
            .finish_non_exhaustive()
    }
}

impl EndpointSessionHandle {
    pub fn fence(&self) -> &SessionFence {
        &self.fence
    }

    pub fn transport_session_id(&self) -> &str {
        &self.fence.transport_session_id
    }

    pub fn hello_ack(&self) -> &HelloAck {
        &self.hello_ack
    }

    pub fn heartbeat_interval(&self) -> Duration {
        Duration::from_secs(u64::from(self.hello_ack.heartbeat_interval_seconds))
    }

    pub fn credential_expires_unix_ms(&self) -> u64 {
        self.hello_ack.credential_expires_unix_ms
    }

    pub fn reconciliation_plan(&self) -> &ReconcilePlan {
        &self.reconciliation_plan
    }

    /// Confirm only after the caller has applied every server-authoritative
    /// reconciliation action to endpoint-local state.
    pub async fn activate_after_reconciliation(&mut self) -> Result<(), EndpointTransportError> {
        if !self.reconciliation_pending {
            return Err(EndpointTransportError::AlreadyActive);
        }
        let request = EndpointSessionRequest {
            body: Some(endpoint_session_request::Body::ReconcileApplied(
                ReconcileApplied {
                    fence: Some(self.fence.clone()),
                    reconciliation_id: self.reconciliation_plan.reconciliation_id.clone(),
                },
            )),
        };
        self.outbound
            .send(request)
            .await
            .map_err(|_| EndpointTransportError::OutboundClosed)?;
        let activated =
            match receive_handshake_frame(&mut self.inbound, "ReconcileActivated").await? {
                endpoint_session_response::Body::ReconcileActivated(activated) => activated,
                other => {
                    return Err(EndpointTransportError::Protocol(format!(
                        "expected ReconcileActivated, received {}",
                        response_body_name(&other)
                    )))
                }
            };
        validate_reconcile_activated(
            &activated,
            &self.fence,
            &self.reconciliation_plan.reconciliation_id,
        )?;
        self.reconciliation_pending = false;
        Ok(())
    }

    /// Enqueue a frame without hiding local backpressure. Before activation,
    /// only fenced heartbeats may keep recovery alive.
    pub fn send(&self, body: endpoint_session_request::Body) -> Result<(), EndpointTransportError> {
        if self.reconciliation_pending
            && !matches!(&body, endpoint_session_request::Body::Heartbeat(_))
        {
            return Err(EndpointTransportError::ReconciliationPending);
        }
        validate_active_request(&body, &self.fence)?;
        self.validate_known_command_callback(&body)?;
        self.outbound
            .try_send(EndpointSessionRequest { body: Some(body) })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => EndpointTransportError::Backpressure,
                mpsc::error::TrySendError::Closed(_) => EndpointTransportError::OutboundClosed,
            })
    }

    /// Enqueue a durable callback without converting temporary queue pressure
    /// into a reconnect. Command results and attempt events use this path
    /// because their journal entries remain pending until the corresponding
    /// server ACK arrives.
    pub async fn send_durable(
        &self,
        body: endpoint_session_request::Body,
    ) -> Result<(), EndpointTransportError> {
        if self.reconciliation_pending {
            return Err(EndpointTransportError::ReconciliationPending);
        }
        validate_active_request(&body, &self.fence)?;
        self.validate_known_command_callback(&body)?;
        self.outbound
            .send(EndpointSessionRequest { body: Some(body) })
            .await
            .map_err(|_| EndpointTransportError::OutboundClosed)
    }

    pub async fn next(&mut self) -> Result<EndpointSessionResponse, EndpointTransportError> {
        if self.reconciliation_pending {
            return Err(EndpointTransportError::ReconciliationPending);
        }
        let response = match self.inbound.message().await {
            Ok(Some(response)) => response,
            Ok(None) => return Err(EndpointTransportError::InboundClosed),
            Err(status) => return Err(classify_stream_status(status)),
        };
        self.validate_active_response(&response)?;
        Ok(response)
    }

    /// Recovery has no inbound application frames before activation. Observe
    /// stream loss while physical cleanup runs so it cannot outlive its fence.
    pub async fn reconciliation_closed(&mut self) -> EndpointTransportError {
        if !self.reconciliation_pending {
            return EndpointTransportError::AlreadyActive;
        }
        match self.inbound.message().await {
            Ok(None) => EndpointTransportError::InboundClosed,
            Err(status) => classify_stream_status(status),
            Ok(Some(_)) => EndpointTransportError::Protocol(
                "received application traffic before reconciliation was applied".to_owned(),
            ),
        }
    }

    /// Half-close the ordinary request stream and wait for the gateway to close
    /// its response stream after session cleanup.
    pub async fn close(self) -> Result<(), EndpointTransportError> {
        if self.reconciliation_pending {
            return Ok(());
        }
        let EndpointSessionHandle {
            outbound,
            mut inbound,
            ..
        } = self;
        drop(outbound);
        loop {
            match inbound.message().await {
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(status) => return Err(classify_stream_status(status)),
            }
        }
        Ok(())
    }

    fn validate_known_command_callback(
        &self,
        body: &endpoint_session_request::Body,
    ) -> Result<(), EndpointTransportError> {
        let (command_id, digest) = match body {
            endpoint_session_request::Body::CommandAccepted(accepted) => (
                &accepted.command_id,
                Some(accepted.payload_digest.as_slice()),
            ),
            endpoint_session_request::Body::CommandResult(result) => (&result.command_id, None),
            _ => return Ok(()),
        };
        let commands = self.command_digests.lock().map_err(|_| {
            EndpointTransportError::Protocol("command digest registry is poisoned".to_owned())
        })?;
        let expected = commands.get(command_id).ok_or_else(|| {
            EndpointTransportError::InvalidRequest(format!(
                "callback references unknown command {command_id}"
            ))
        })?;
        if digest.is_some_and(|digest| digest != expected.as_slice()) {
            return Err(EndpointTransportError::InvalidRequest(format!(
                "callback digest does not match command {command_id}"
            )));
        }
        Ok(())
    }

    fn validate_active_response(
        &self,
        response: &EndpointSessionResponse,
    ) -> Result<(), EndpointTransportError> {
        let body = response.body.as_ref().ok_or_else(|| {
            EndpointTransportError::Protocol("gateway frame had no typed body".to_owned())
        })?;
        match body {
            endpoint_session_response::Body::Command(command) => {
                validate_endpoint_command(command, self.fence.connection_generation)?;
                let mut commands = self.command_digests.lock().map_err(|_| {
                    EndpointTransportError::Protocol(
                        "command digest registry is poisoned".to_owned(),
                    )
                })?;
                if let Some(existing) = commands.get(&command.command_id) {
                    if existing != &command.payload_digest {
                        return Err(EndpointTransportError::Protocol(format!(
                            "command {} was replayed with a different digest",
                            command.command_id
                        )));
                    }
                } else {
                    commands.insert(command.command_id.clone(), command.payload_digest.clone());
                }
                Ok(())
            }
            endpoint_session_response::Body::CommandAcceptedAck(ack) => {
                parse_uuid("command accepted ACK command_id", &ack.command_id)?;
                Ok(())
            }
            endpoint_session_response::Body::CommandResultAck(ack) => {
                parse_uuid("command result ACK command_id", &ack.command_id)?;
                parse_uuid("command result ACK result_id", &ack.result_id)?;
                if let Ok(mut commands) = self.command_digests.lock() {
                    commands.remove(&ack.command_id);
                }
                Ok(())
            }
            endpoint_session_response::Body::AttemptEventAck(ack) => {
                parse_uuid("attempt event ACK event_id", &ack.event_id)?;
                Ok(())
            }
            endpoint_session_response::Body::SupervisorReleased(_)
            | endpoint_session_response::Body::WorkAvailable(_)
            | endpoint_session_response::Body::WorkAssignments(_)
            | endpoint_session_response::Body::Drain(_) => Ok(()),
            endpoint_session_response::Body::HelloAck(_)
            | endpoint_session_response::Body::ReconcilePlan(_)
            | endpoint_session_response::Body::ReconcileActivated(_) => {
                Err(EndpointTransportError::Protocol(
                    "gateway repeated a handshake frame on an active session".to_owned(),
                ))
            }
        }
    }
}

fn classify_stream_status(status: Status) -> EndpointTransportError {
    // Tonic flattens client-side H2 body failures into Status. Keep that
    // transport meaning without making every application Internal retryable.
    if status.message().starts_with(TONIC_H2_ERROR_PREFIX) {
        EndpointTransportError::Stream(status)
    } else {
        EndpointTransportError::Rpc(status)
    }
}

/// Establish one exact-version transport session and obtain the durable
/// reconciliation plan. The endpoint remains fenced from new work until the
/// caller applies that plan and acknowledges it on the returned handle.
pub async fn connect_endpoint_session(
    request: EndpointConnectRequest,
) -> Result<EndpointSessionHandle, EndpointTransportError> {
    validate_connect_request(&request)?;

    let endpoint = Endpoint::new(request.gateway_uri.clone())?
        .connect_timeout(CONNECT_TIMEOUT)
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true);
    // Tonic's connect_timeout bounds TCP, but not the subsequent TLS handshake.
    let channel = tokio::time::timeout(CONNECT_TIMEOUT, endpoint.connect())
        .await
        .map_err(|_| EndpointTransportError::HandshakeTimeout("TCP/TLS connection"))??;
    let mut client = EndpointGatewayServiceClient::new(channel)
        .max_decoding_message_size(ENDPOINT_GATEWAY_MAX_MESSAGE_BYTES)
        .max_encoding_message_size(ENDPOINT_GATEWAY_MAX_MESSAGE_BYTES);

    let (outbound, receiver) = mpsc::channel(OUTBOUND_BUFFER_CAPACITY);
    outbound
        .send(EndpointSessionRequest {
            body: Some(endpoint_session_request::Body::Hello(request.hello.clone())),
        })
        .await
        .map_err(|_| EndpointTransportError::OutboundClosed)?;

    let mut stream_request = Request::new(ReceiverStream::new(receiver));
    let authorization: MetadataValue<_> = format!("Bearer {}", request.access_token)
        .parse()
        .map_err(|_| {
            EndpointTransportError::InvalidRequest(
                "access token cannot be represented as gRPC metadata".to_owned(),
            )
        })?;
    stream_request
        .metadata_mut()
        .insert("authorization", authorization);
    // Bound response headers without putting a deadline on the long-lived stream.
    let mut inbound =
        tokio::time::timeout(HANDSHAKE_TIMEOUT, client.endpoint_session(stream_request))
            .await
            .map_err(|_| {
                EndpointTransportError::HandshakeTimeout("EndpointSession response headers")
            })?
            .map_err(classify_stream_status)?
            .into_inner();

    let hello_ack = match receive_handshake_frame(&mut inbound, "HelloAck").await? {
        endpoint_session_response::Body::HelloAck(ack) => ack,
        other => {
            return Err(EndpointTransportError::Protocol(format!(
                "expected HelloAck, received {}",
                response_body_name(&other)
            )))
        }
    };
    validate_hello_ack(&hello_ack)?;

    let fence = SessionFence {
        compute_endpoint_id: request.hello.compute_endpoint_id.clone(),
        connection_generation: request.hello.connection_generation,
        transport_session_id: hello_ack.transport_session_id.clone(),
    };
    let command_digests = request
        .recovery
        .commands
        .iter()
        .map(|command| (command.command_id.clone(), command.payload_digest.clone()))
        .collect();
    outbound
        .send(EndpointSessionRequest {
            body: Some(endpoint_session_request::Body::ReconcileSnapshot(
                ReconcileSnapshot {
                    fence: Some(fence.clone()),
                    snapshot_id: request.recovery.snapshot_id.clone(),
                    active_attempts: request.recovery.active_attempts,
                    commands: request.recovery.commands,
                    unacked_attempt_event_ids: request.recovery.unacked_attempt_event_ids,
                },
            )),
        })
        .await
        .map_err(|_| EndpointTransportError::OutboundClosed)?;

    let reconciliation_plan = match receive_handshake_frame(&mut inbound, "ReconcilePlan").await? {
        endpoint_session_response::Body::ReconcilePlan(plan) => plan,
        other => {
            return Err(EndpointTransportError::Protocol(format!(
                "expected ReconcilePlan, received {}",
                response_body_name(&other)
            )))
        }
    };
    validate_reconciliation_plan(&request.recovery.snapshot_id, &reconciliation_plan)?;

    Ok(EndpointSessionHandle {
        fence,
        hello_ack,
        reconciliation_plan,
        reconciliation_pending: true,
        command_digests: Mutex::new(command_digests),
        outbound,
        inbound,
    })
}

async fn receive_handshake_frame(
    inbound: &mut Streaming<EndpointSessionResponse>,
    expected: &'static str,
) -> Result<endpoint_session_response::Body, EndpointTransportError> {
    let response = tokio::time::timeout(HANDSHAKE_TIMEOUT, inbound.message())
        .await
        .map_err(|_| EndpointTransportError::HandshakeTimeout(expected))?;
    let response = match response {
        Ok(Some(response)) => response,
        Ok(None) => return Err(EndpointTransportError::InboundClosed),
        Err(status) => return Err(classify_stream_status(status)),
    };
    response.body.ok_or_else(|| {
        EndpointTransportError::Protocol(format!("{expected} frame had no typed body"))
    })
}

fn validate_connect_request(
    request: &EndpointConnectRequest,
) -> Result<(), EndpointTransportError> {
    if request.gateway_uri.trim().is_empty() {
        return Err(EndpointTransportError::InvalidRequest(
            "gateway_uri is required".to_owned(),
        ));
    }
    if request.access_token.trim().is_empty() {
        return Err(EndpointTransportError::InvalidRequest(
            "access_token is required".to_owned(),
        ));
    }
    parse_uuid("compute_endpoint_id", &request.hello.compute_endpoint_id)?;
    if request.hello.machine_id.trim().is_empty() {
        return Err(EndpointTransportError::InvalidRequest(
            "machine_id is required".to_owned(),
        ));
    }
    if request.hello.connection_generation == 0 {
        return Err(EndpointTransportError::InvalidRequest(
            "connection_generation must be non-zero".to_owned(),
        ));
    }
    if request.hello.endpoint_version.trim().is_empty() {
        return Err(EndpointTransportError::InvalidRequest(
            "endpoint_version is required".to_owned(),
        ));
    }
    if request.hello.protocol_revision != CURRENT_ENDPOINT_PROTOCOL_REVISION as i32 {
        return Err(EndpointTransportError::InvalidRequest(format!(
            "only {} is supported",
            CURRENT_ENDPOINT_PROTOCOL_REVISION.as_str_name()
        )));
    }
    parse_uuid("snapshot_id", &request.recovery.snapshot_id)?;
    for command in &request.recovery.commands {
        parse_uuid("recovery command_id", &command.command_id)?;
        validate_digest("recovery command payload_digest", &command.payload_digest)?;
    }
    for event_id in &request.recovery.unacked_attempt_event_ids {
        parse_uuid("unacked attempt event_id", event_id)?;
    }
    Ok(())
}

fn validate_hello_ack(
    ack: &athena_proto::runtime::endpoint::v1::HelloAck,
) -> Result<(), EndpointTransportError> {
    parse_uuid("transport_session_id", &ack.transport_session_id)?;
    if ack.protocol_revision != CURRENT_ENDPOINT_PROTOCOL_REVISION as i32 {
        return Err(EndpointTransportError::Protocol(format!(
            "gateway selected unsupported protocol revision {}",
            ack.protocol_revision
        )));
    }
    if ack.lease_ttl_seconds == 0 || ack.heartbeat_interval_seconds == 0 {
        return Err(EndpointTransportError::Protocol(
            "gateway returned a zero lease or heartbeat interval".to_owned(),
        ));
    }
    if ack.heartbeat_interval_seconds >= ack.lease_ttl_seconds {
        return Err(EndpointTransportError::Protocol(
            "heartbeat interval must be shorter than the lease TTL".to_owned(),
        ));
    }
    Ok(())
}

fn validate_reconciliation_plan(
    expected_snapshot_id: &str,
    plan: &ReconcilePlan,
) -> Result<(), EndpointTransportError> {
    parse_uuid("reconciliation_id", &plan.reconciliation_id)?;
    if plan.snapshot_id != expected_snapshot_id {
        return Err(EndpointTransportError::Protocol(format!(
            "ReconcilePlan snapshot {} does not match offered snapshot {}",
            plan.snapshot_id, expected_snapshot_id
        )));
    }
    Ok(())
}

fn validate_reconcile_activated(
    activated: &ReconcileActivated,
    expected_fence: &SessionFence,
    expected_reconciliation_id: &str,
) -> Result<(), EndpointTransportError> {
    validate_fence(activated.fence.as_ref(), expected_fence)?;
    parse_uuid(
        "reconciliation activation reconciliation_id",
        &activated.reconciliation_id,
    )?;
    if activated.reconciliation_id != expected_reconciliation_id {
        return Err(EndpointTransportError::Protocol(
            "reconciliation activation does not match the applied plan".to_owned(),
        ));
    }
    Ok(())
}

fn validate_endpoint_command(
    command: &EndpointCommand,
    connection_generation: u64,
) -> Result<(), EndpointTransportError> {
    parse_uuid("command_id", &command.command_id)?;
    if command.target_connection_generation != connection_generation {
        return Err(EndpointTransportError::Protocol(format!(
            "command {} targets stale connection generation {}",
            command.command_id, command.target_connection_generation
        )));
    }
    if command.payload.is_none() {
        return Err(EndpointTransportError::Protocol(format!(
            "command {} has no typed payload",
            command.command_id
        )));
    }
    validate_digest("command payload_digest", &command.payload_digest)?;
    if command.payload_digest.as_slice() != endpoint_command_payload_digest(command).as_slice() {
        return Err(EndpointTransportError::Protocol(format!(
            "command {} payload digest does not match its typed payload",
            command.command_id
        )));
    }
    Ok(())
}

fn validate_active_request(
    body: &endpoint_session_request::Body,
    expected_fence: &SessionFence,
) -> Result<(), EndpointTransportError> {
    match body {
        endpoint_session_request::Body::Heartbeat(heartbeat) => {
            validate_fence(heartbeat.fence.as_ref(), expected_fence)
        }
        endpoint_session_request::Body::CommandAccepted(accepted) => {
            validate_command_accepted(accepted, expected_fence)
        }
        endpoint_session_request::Body::CommandResult(result) => {
            validate_command_result(result, expected_fence)
        }
        endpoint_session_request::Body::AttemptEvent(event) => {
            validate_attempt_event(event, expected_fence)
        }
        endpoint_session_request::Body::WorkClaim(claim) => {
            validate_work_claim(claim, expected_fence)
        }
        endpoint_session_request::Body::SupervisorRelease(release) => {
            validate_fence(release.fence.as_ref(), expected_fence)
        }
        endpoint_session_request::Body::Hello(_)
        | endpoint_session_request::Body::ReconcileSnapshot(_)
        | endpoint_session_request::Body::ReconcileApplied(_) => {
            Err(EndpointTransportError::InvalidRequest(
                "handshake frames cannot be sent on an active session".to_owned(),
            ))
        }
    }
}

fn validate_command_accepted(
    accepted: &CommandAccepted,
    expected_fence: &SessionFence,
) -> Result<(), EndpointTransportError> {
    validate_fence(accepted.fence.as_ref(), expected_fence)?;
    parse_uuid("command_id", &accepted.command_id)?;
    validate_digest("payload_digest", &accepted.payload_digest)
}

fn validate_command_result(
    result: &CommandResult,
    expected_fence: &SessionFence,
) -> Result<(), EndpointTransportError> {
    validate_fence(result.fence.as_ref(), expected_fence)?;
    parse_uuid("command_id", &result.command_id)?;
    parse_uuid("result_id", &result.result_id)?;
    if result.outcome.is_none() {
        return Err(EndpointTransportError::InvalidRequest(
            "command result outcome is required".to_owned(),
        ));
    }
    Ok(())
}

fn validate_attempt_event(
    event: &AttemptEvent,
    expected_fence: &SessionFence,
) -> Result<(), EndpointTransportError> {
    validate_fence(event.fence.as_ref(), expected_fence)?;
    parse_uuid("attempt event_id", &event.event_id)?;
    let attempt = event.attempt.as_ref().ok_or_else(|| {
        EndpointTransportError::InvalidRequest("attempt fence is required".to_owned())
    })?;
    parse_uuid("execution_attempt_id", &attempt.execution_attempt_id)?;
    parse_uuid("dispatch_id", &attempt.dispatch_id)?;
    parse_uuid(
        "compute_endpoint_backend_id",
        &attempt.compute_endpoint_backend_id,
    )?;
    let resource_report = matches!(
        &event.event,
        Some(
            athena_proto::runtime::endpoint::v1::attempt_event::Event::KubernetesResourceCleaned(_)
        )
    ) || matches!(&event.event, Some(athena_proto::runtime::endpoint::v1::attempt_event::Event::ResourceCreated(report))
            if matches!(report.resource, Some(athena_proto::runtime::endpoint::v1::attempt_resource_created::Resource::Kubernetes(_))));
    if attempt.dispatch_token.trim().is_empty() && !resource_report {
        return Err(EndpointTransportError::InvalidRequest(
            "dispatch_token is required".to_owned(),
        ));
    }
    if event.event.is_none() {
        return Err(EndpointTransportError::InvalidRequest(
            "attempt event body is required".to_owned(),
        ));
    }
    Ok(())
}

fn validate_work_claim(
    claim: &WorkClaim,
    expected_fence: &SessionFence,
) -> Result<(), EndpointTransportError> {
    validate_fence(claim.fence.as_ref(), expected_fence)?;
    if claim.available_slots > 0 && claim.compute_endpoint_backend_id.is_none() {
        return Err(EndpointTransportError::InvalidRequest(
            "work claim with capacity requires a backend".to_owned(),
        ));
    }
    if let Some(backend_id) = claim.compute_endpoint_backend_id.as_deref() {
        parse_uuid("compute_endpoint_backend_id", backend_id)?;
    }
    for renewal in &claim.lease_renewals {
        parse_uuid("lease execution_attempt_id", &renewal.execution_attempt_id)?;
        parse_uuid("lease dispatch_id", &renewal.dispatch_id)?;
    }
    Ok(())
}

fn validate_fence(
    actual: Option<&SessionFence>,
    expected: &SessionFence,
) -> Result<(), EndpointTransportError> {
    let actual = actual.ok_or_else(|| {
        EndpointTransportError::InvalidRequest("session fence is required".to_owned())
    })?;
    if actual != expected {
        return Err(EndpointTransportError::InvalidRequest(
            "session fence does not match the admitted transport".to_owned(),
        ));
    }
    Ok(())
}

fn validate_digest(label: &str, value: &[u8]) -> Result<(), EndpointTransportError> {
    if value.len() != SHA256_BYTES {
        return Err(EndpointTransportError::InvalidRequest(format!(
            "{label} must be a 32-byte SHA-256 digest"
        )));
    }
    Ok(())
}

fn parse_uuid(label: &str, value: &str) -> Result<Uuid, EndpointTransportError> {
    Uuid::parse_str(value)
        .map_err(|_| EndpointTransportError::InvalidRequest(format!("{label} must be a UUID")))
}

fn response_body_name(body: &endpoint_session_response::Body) -> &'static str {
    match body {
        endpoint_session_response::Body::HelloAck(_) => "HelloAck",
        endpoint_session_response::Body::SupervisorReleased(_) => "SupervisorReleased",
        endpoint_session_response::Body::ReconcilePlan(_) => "ReconcilePlan",
        endpoint_session_response::Body::ReconcileActivated(_) => "ReconcileActivated",
        endpoint_session_response::Body::Command(_) => "EndpointCommand",
        endpoint_session_response::Body::CommandAcceptedAck(_) => "CommandAcceptedAck",
        endpoint_session_response::Body::CommandResultAck(_) => "CommandResultAck",
        endpoint_session_response::Body::AttemptEventAck(_) => "AttemptEventAck",
        endpoint_session_response::Body::WorkAvailable(_) => "WorkAvailable",
        endpoint_session_response::Body::WorkAssignments(_) => "WorkAssignments",
        endpoint_session_response::Body::Drain(_) => "DrainEndpoint",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use athena_proto::runtime::endpoint::v1::{
        endpoint_session_request, EndpointHeartbeat, EndpointRole,
    };

    fn hello() -> Hello {
        Hello {
            compute_endpoint_id: Uuid::new_v4().to_string(),
            machine_id: "machine-1".to_owned(),
            connection_generation: 7,
            role: EndpointRole::Sync as i32,
            endpoint_version: "0.1.0".to_owned(),
            protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION as i32,
            backend: None,
            repositories: Vec::new(),
            authoring_contexts: Vec::new(),
        }
    }

    fn fence(hello: &Hello) -> SessionFence {
        SessionFence {
            compute_endpoint_id: hello.compute_endpoint_id.clone(),
            connection_generation: hello.connection_generation,
            transport_session_id: Uuid::new_v4().to_string(),
        }
    }

    fn connect_request(protocol_revision: i32) -> EndpointConnectRequest {
        let mut hello = hello();
        hello.protocol_revision = protocol_revision;
        EndpointConnectRequest {
            gateway_uri: "http://127.0.0.1:50051".to_owned(),
            access_token: "endpoint-token".to_owned(),
            hello,
            recovery: EndpointRecoveryState {
                snapshot_id: Uuid::new_v4().to_string(),
                active_attempts: Vec::new(),
                commands: Vec::new(),
                unacked_attempt_event_ids: Vec::new(),
            },
        }
    }

    #[test]
    fn exact_protocol_revision_is_bilateral() {
        validate_connect_request(&connect_request(CURRENT_ENDPOINT_PROTOCOL_REVISION as i32))
            .expect("matching endpoint protocol revision");
        let ack = HelloAck {
            transport_session_id: Uuid::new_v4().to_string(),
            protocol_revision: CURRENT_ENDPOINT_PROTOCOL_REVISION as i32,
            lease_ttl_seconds: 60,
            heartbeat_interval_seconds: 20,
            credential_expires_unix_ms: 1,
        };
        validate_hello_ack(&ack).expect("matching protocol revision");

        for revision in [
            0,
            CURRENT_ENDPOINT_PROTOCOL_REVISION as i32 - 1,
            CURRENT_ENDPOINT_PROTOCOL_REVISION as i32 + 1,
            i32::MAX,
        ] {
            assert!(matches!(
                validate_connect_request(&connect_request(revision)),
                Err(EndpointTransportError::InvalidRequest(_))
            ));
            let incompatible_ack = HelloAck {
                protocol_revision: revision,
                ..ack.clone()
            };
            assert!(matches!(
                validate_hello_ack(&incompatible_ack),
                Err(EndpointTransportError::Protocol(_))
            ));
        }
    }

    #[test]
    fn active_messages_require_the_exact_transport_fence() {
        let hello = hello();
        let expected = fence(&hello);
        let heartbeat = EndpointHeartbeat {
            fence: Some(expected.clone()),
            drain_state: 1,
            repositories: Vec::new(),
            command_queue_depth: 0,
            callback_queue_depth: 0,
            authoring_contexts: Vec::new(),
        };
        validate_active_request(
            &endpoint_session_request::Body::Heartbeat(heartbeat.clone()),
            &expected,
        )
        .expect("matching fence");

        let mut stale = heartbeat;
        stale.fence.as_mut().expect("fence").connection_generation -= 1;
        assert!(matches!(
            validate_active_request(&endpoint_session_request::Body::Heartbeat(stale), &expected),
            Err(EndpointTransportError::InvalidRequest(_))
        ));
    }

    #[test]
    fn activation_ack_requires_the_exact_plan_and_transport_fence() {
        let hello = hello();
        let expected = fence(&hello);
        let reconciliation_id = Uuid::new_v4().to_string();
        let activated = ReconcileActivated {
            fence: Some(expected.clone()),
            reconciliation_id: reconciliation_id.clone(),
        };
        validate_reconcile_activated(&activated, &expected, &reconciliation_id)
            .expect("matching activation");

        let mut stale = activated.clone();
        stale
            .fence
            .as_mut()
            .expect("activation fence")
            .connection_generation -= 1;
        assert!(validate_reconcile_activated(&stale, &expected, &reconciliation_id).is_err());

        assert!(
            validate_reconcile_activated(&activated, &expected, &Uuid::new_v4().to_string())
                .is_err()
        );
    }

    #[test]
    fn callback_ids_and_digests_are_stable_contract_fields() {
        let hello = hello();
        let expected = fence(&hello);
        let accepted = CommandAccepted {
            fence: Some(expected.clone()),
            command_id: Uuid::new_v4().to_string(),
            payload_digest: vec![7; SHA256_BYTES],
        };
        validate_active_request(
            &endpoint_session_request::Body::CommandAccepted(accepted.clone()),
            &expected,
        )
        .expect("valid callback");

        let invalid = CommandAccepted {
            payload_digest: vec![7; SHA256_BYTES - 1],
            ..accepted
        };
        assert!(matches!(
            validate_active_request(
                &endpoint_session_request::Body::CommandAccepted(invalid),
                &expected
            ),
            Err(EndpointTransportError::InvalidRequest(_))
        ));
    }

    #[test]
    fn classifies_tonic_h2_body_failures_as_transport_errors() {
        let transport = classify_stream_status(Status::internal(
            "h2 protocol error: error reading a body from connection",
        ));
        assert!(matches!(transport, EndpointTransportError::Stream(_)));

        let application = classify_stream_status(Status::internal("durable reconciliation failed"));
        assert!(matches!(application, EndpointTransportError::Rpc(_)));
    }
}
