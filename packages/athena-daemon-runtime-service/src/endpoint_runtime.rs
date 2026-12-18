//! Endpoint lifecycle above the typed gRPC stream.
//! The transport is deliberately dumb. This coordinator durably accepts work,
//! applies server-authoritative recovery, exposes bounded credit, and only
//! acknowledges results/events after the server confirms them.

mod application_error;
pub use application_error::EndpointApplicationError;

mod command_control;
mod digest;
mod event_outbox;
mod heartbeat;
use event_outbox::attempt_event_identity;
pub(crate) use event_outbox::persist_attempt_event_draft;
use heartbeat::heartbeat_frame;
pub(crate) mod readiness;
mod recovery;
mod timing;
mod work_claims;
use work_claims::WorkClaims;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

#[cfg(test)]
use athena_core_control::FailureCertainty;
use athena_core_control::FailureKind;
use athena_proto::{
    endpoint_command_payload_digest,
    runtime::endpoint::v1::{
        attempt_event, command_result, endpoint_command, endpoint_session_request,
        endpoint_session_response, ActiveAttempt, AttemptEvent, AttemptFailed, AttemptFence,
        AttemptKilled, AttemptReconcileDisposition, AuthoringContextObservation, CommandAccepted,
        CommandReconcileDisposition, CommandResult, EndpointCommand, LocalCommandPhase,
        LocalCommandState, RepositoryObservation, WorkClaim,
    },
};
use prost::Message;
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, watch, Mutex, Semaphore};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use command_control::{
    ambiguous_command_outcome, cancelled_command_result, command_crash_replay_policy,
    command_drain_grace, command_is_control, validate_durable_ack, CrashReplayPolicy,
};
use digest::{hex_decode_32, hex_encode};
use recovery::{
    active_attempt_from_resource, merge_pending_event_attempts, pending_attempt_events,
    recovery_state, replay_frames, validate_recovered_attempt_fence, validate_recovered_command,
};
use timing::{
    application_drain_grace, credential_refresh_deadline, merge_drain_window, unix_time_millis,
};

use crate::failure_projection::{endpoint_application_failure, known_failure};
use crate::{
    endpoint_transport::{
        connect_endpoint_session, EndpointConnectRequest, EndpointRecoveryState,
        EndpointTransportError,
    },
    journal::{
        CommandStartDisposition, ConnectionFact, EndpointJournal,
        EndpointRole as JournalEndpointRole, JournalError, ManagedResource,
        PendingCommandCancellationDisposition, PendingLaunch, RecoverySnapshot,
    },
    lifecycle::LifecycleError,
};

const DEFAULT_DRAIN_GRACE: Duration = Duration::from_secs(30);
const LOCAL_COMMAND_CONCURRENCY_LIMIT: usize = 128;
const COMMAND_COMPLETION_BUFFER: usize = LOCAL_COMMAND_CONCURRENCY_LIMIT;
const DRAIN_POLL_INTERVAL: Duration = Duration::from_millis(50);
const JOURNAL_PRUNE_INTERVAL: Duration = Duration::from_secs(15 * 60);

type ApplicationFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, EndpointApplicationError>> + Send + 'a>>;

#[derive(Debug, thiserror::Error)]
pub enum EndpointRuntimeError {
    #[error(transparent)]
    Transport(#[from] EndpointTransportError),
    #[error(transparent)]
    Journal(#[from] JournalError),
    #[error(transparent)]
    Lifecycle(#[from] LifecycleError),
    #[error("endpoint recovery failed: {0}")]
    Recovery(String),
    #[error("endpoint application failed: {0}")]
    Application(String),
    #[error("endpoint protocol failed: {0}")]
    Protocol(String),
    #[error("endpoint drain deadline expired: {0}")]
    DrainIncomplete(String),
    #[error("endpoint credential must be refreshed before {expires_unix_ms}")]
    CredentialRefreshRequired { expires_unix_ms: u64 },
    #[error("endpoint shutdown requested during connection setup")]
    ShutdownRequested,
}

#[derive(Debug, Clone, Default)]
pub struct EndpointRuntimeSnapshot {
    pub active_attempts: Vec<ActiveAttempt>,
    pub repositories: Vec<RepositoryObservation>,
    pub authoring_contexts: Vec<AuthoringContextObservation>,
    pub available_slots: u32,
    pub command_queue_depth: u32,
    pub callback_queue_depth: u32,
}

#[derive(Debug)]
pub struct AttemptEventDraft {
    pub event_id: String,
    pub attempt: AttemptFence,
    pub event: attempt_event::Event,
}

#[derive(Debug)]
struct RecoveredCommandExecution {
    command: EndpointCommand,
    was_running: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptRecoveryMode {
    FreshProcess,
    LiveReconnect,
}

#[derive(Debug)]
struct DrainWindow {
    deadline: tokio::time::Instant,
    application_pending: bool,
}

#[derive(Debug, Default)]
struct DrainProgress {
    commands: usize,
    events: usize,
    resources: usize,
    active_attempts: usize,
    queued_terminal_events: usize,
    queued_command_completions: usize,
    application_pending: bool,
}

impl DrainProgress {
    fn is_complete(&self) -> bool {
        self.commands == 0
            && self.events == 0
            && self.resources == 0
            && self.active_attempts == 0
            && self.queued_terminal_events == 0
            && self.queued_command_completions == 0
            && !self.application_pending
    }

    fn summary(&self) -> String {
        format!(
            "{} commands, {} attempt events, {} resources, {} active attempts, \
             {} queued terminal events, {} queued command completions, application_pending={}",
            self.commands,
            self.events,
            self.resources,
            self.active_attempts,
            self.queued_terminal_events,
            self.queued_command_completions,
            self.application_pending,
        )
    }
}

/// The endpoint product supplies physical workspace and execution behavior;
/// this coordinator owns delivery, replay, and transport fencing.
pub trait EndpointRuntimeApplication: Send + Sync + 'static {
    /// Refresh endpoint-local repository and materialization facts before they
    /// cross the durable server boundary. Implementations without observable
    /// workspace state may keep the default no-op.
    fn refresh_snapshot(&self) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn snapshot(&self) -> EndpointRuntimeSnapshot;

    fn capacity_released(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(std::future::pending())
    }

    fn handle_command(
        &self,
        command: EndpointCommand,
    ) -> ApplicationFuture<'_, command_result::Outcome>;

    /// Release application-owned terminal handles only after the exact
    /// command result is durably acknowledged by the server.
    fn command_result_acknowledged(&self, _command_id: String) -> ApplicationFuture<'_, ()> {
        Box::pin(async { Ok(()) })
    }

    fn accept_assignment(
        &self,
        assignment: athena_proto::runtime::endpoint::v1::AttemptAssignment,
    ) -> ApplicationFuture<'_, ()>;

    fn reconcile_kubernetes(
        &self,
        plans: Vec<athena_proto::runtime::endpoint::v1::KubernetesDispatchPlan>,
    ) -> ApplicationFuture<'_, ()> {
        Box::pin(async move {
            if plans.is_empty() {
                Ok(())
            } else {
                Err(EndpointApplicationError::known_failed_precondition(
                    "kubernetes_unavailable",
                    "application does not supervise Kubernetes",
                ))
            }
        })
    }

    fn cancel_dispatch(&self, dispatch_id: String) -> ApplicationFuture<'_, ()>;

    /// Validate that a server-approved Continue still names the live execution.
    /// Preserve its assignment, worker authority, and physical resource.
    /// Recovery credentials belong to lifecycle recovery, not this boundary.
    fn continue_live(&self, attempt: ActiveAttempt) -> ApplicationFuture<'_, ()>;

    /// Retire a live resource whose durable server owner is already gone,
    /// without synthesizing another terminal callback.
    fn discard_live(&self, dispatch_id: String) -> ApplicationFuture<'_, ()>;

    fn cleanup_recovered(&self, resource: ManagedResource) -> ApplicationFuture<'_, ()>;

    fn cleanup_pending_launch(&self, pending: PendingLaunch) -> ApplicationFuture<'_, ()>;

    /// Remove attempt-owned execution state after every recovered physical
    /// resource has been retired by fresh-process reconciliation.
    fn cleanup_fresh_process_execution_state(&self) -> ApplicationFuture<'_, ()>;

    fn begin_drain(&self, grace: Duration) -> ApplicationFuture<'_, ()>;
}

pub struct EndpointRuntimeConfig {
    pub connect: EndpointConnectRequest,
    pub boot_id: Uuid,
    pub journal_role: JournalEndpointRole,
    pub drain_grace: Duration,
    activation: Option<watch::Sender<bool>>,
}

impl EndpointRuntimeConfig {
    pub fn with_defaults(
        connect: EndpointConnectRequest,
        boot_id: Uuid,
        journal_role: JournalEndpointRole,
    ) -> Self {
        Self {
            connect,
            boot_id,
            journal_role,
            drain_grace: DEFAULT_DRAIN_GRACE,
            activation: None,
        }
    }

    pub(crate) fn notify_activation(mut self, activation: watch::Sender<bool>) -> Self {
        self.activation = Some(activation);
        self
    }
}

pub struct EndpointRuntime {
    journal: EndpointJournal,
    application: Arc<dyn EndpointRuntimeApplication>,
    terminal_events: watch::Receiver<Result<(), EndpointApplicationError>>,
    command_completions: mpsc::Receiver<Result<CommandResult, EndpointRuntimeError>>,
    command_completion_tx: mpsc::Sender<Result<CommandResult, EndpointRuntimeError>>,
    active_commands: Arc<Mutex<BTreeSet<String>>>,
    admission_closed: bool,
    boot_recovery_applied: bool,
}

impl EndpointRuntime {
    pub fn new(
        journal: EndpointJournal,
        application: Arc<dyn EndpointRuntimeApplication>,
        terminal_events: watch::Receiver<Result<(), EndpointApplicationError>>,
    ) -> Self {
        let (command_completion_tx, command_completions) = mpsc::channel(COMMAND_COMPLETION_BUFFER);
        Self {
            journal,
            application,
            terminal_events,
            command_completions,
            command_completion_tx,
            active_commands: Arc::new(Mutex::new(BTreeSet::new())),
            admission_closed: false,
            boot_recovery_applied: false,
        }
    }

    pub async fn run_session(
        &mut self,
        mut config: EndpointRuntimeConfig,
        shutdown: CancellationToken,
    ) -> Result<(), EndpointRuntimeError> {
        // A disconnected producer can have failed before this reconnect. Check
        // it before recovery/network work; successful notifications are already
        // represented by the journal snapshot read below.
        self.check_terminal_reporting()?;
        if self.admission_closed {
            return Err(EndpointRuntimeError::DrainIncomplete(
                "endpoint admission is permanently closed for this process".to_owned(),
            ));
        }
        self.journal.prune().await?;
        let recovery_mode = if self.boot_recovery_applied {
            AttemptRecoveryMode::LiveReconnect
        } else {
            AttemptRecoveryMode::FreshProcess
        };
        let mut recovered = self.journal.recover().await?;
        if recovery_mode == AttemptRecoveryMode::FreshProcess {
            if recovered.connection.is_some() {
                self.journal
                    .adopt_process_generation(ConnectionFact {
                        endpoint_id: config.connect.hello.compute_endpoint_id.clone(),
                        boot_id: config.boot_id.to_string(),
                        connection_generation: config.connect.hello.connection_generation,
                        transport_session_id: None,
                        role: config.journal_role.clone(),
                    })
                    .await?;
                recovered = self.journal.recover().await?;
            }
        }
        {
            let mut active_commands = self.active_commands.lock().await;
            active_commands.extend(
                recovered
                    .commands
                    .iter()
                    .filter(|command| command.status == "completed")
                    .map(|command| command.command_id.clone()),
            );
        }
        // Repository and materialization observations can change while the
        // process stays alive. Every reconnect must present the application's
        // current physical state; replaying the launch-time Hello would
        // temporarily regress dirty-work affinity in server-owned state.
        self.application
            .refresh_snapshot()
            .await
            .map_err(application_error)?;
        let external_orchestrator = config
            .connect
            .hello
            .backend
            .as_ref()
            .is_some_and(|backend| {
                athena_proto::execution::v1::ExecutionBackend::try_from(backend.backend)
                    == Ok(athena_proto::execution::v1::ExecutionBackend::Kubernetes)
            });
        let current = self.application.snapshot();
        let base_attempts = match recovery_mode {
            AttemptRecoveryMode::FreshProcess => recovered
                .resources
                .iter()
                .filter_map(active_attempt_from_resource)
                .collect::<Vec<_>>(),
            AttemptRecoveryMode::LiveReconnect => current.active_attempts.clone(),
        };
        // External orchestrators (Kubernetes) own no process-local execution
        // recovery. Pending reports replay directly; durable dispatch plans
        // recover resources after admission.
        let local_attempts = if external_orchestrator {
            Vec::new()
        } else {
            merge_pending_event_attempts(base_attempts, &recovered)?
        };
        config.connect.hello.repositories = current.repositories;
        config.connect.hello.authoring_contexts = current.authoring_contexts.clone();
        config.connect.recovery = recovery_state(&recovered, &local_attempts)?;
        // Connect before physical recovery so cleanup can renew this fenced
        // session while the existing journal obligations remain unfinished.
        let mut session = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Err(EndpointRuntimeError::ShutdownRequested),
            result = connect_endpoint_session(config.connect.clone()) => result?,
        };
        let plan = session.reconciliation_plan().clone();
        let fence = session.fence().clone();
        let (replay_commands, generated_attempt_events) = {
            let recovery = self.apply_reconciliation(
                &plan,
                &recovered,
                &local_attempts,
                &fence.compute_endpoint_id,
                fence.connection_generation,
                recovery_mode,
            );
            tokio::pin!(recovery);
            let mut heartbeat = tokio::time::interval_at(
                tokio::time::Instant::now() + session.heartbeat_interval(),
                session.heartbeat_interval(),
            );
            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let refresh = tokio::time::sleep_until(credential_refresh_deadline(
                session.credential_expires_unix_ms(),
            ));
            tokio::pin!(refresh);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => return Err(EndpointRuntimeError::ShutdownRequested),
                    _ = &mut refresh => return Err(EndpointRuntimeError::CredentialRefreshRequired {
                        expires_unix_ms: session.credential_expires_unix_ms(),
                    }),
                    result = &mut recovery => break result?,
                    error = session.reconciliation_closed() => return Err(error.into()),
                    _ = heartbeat.tick() => {
                        let mut snapshot = self.application.snapshot();
                        // Hello already published these observations. Cached
                        // facts must not gain freshness during pending cleanup.
                        snapshot.repositories.clear();
                        snapshot.authoring_contexts.clear();
                        session.send(endpoint_session_request::Body::Heartbeat(heartbeat_frame(
                            &fence, &snapshot, false,
                        )))?;
                    }
                }
            }
        };
        // Set this before the acknowledgement crosses the transport. If that
        // acknowledgement is ambiguous, the next stream still represents an
        // in-process reconnect and must never repeat physical crash recovery.
        self.boot_recovery_applied = true;
        let mut replay = VecDeque::from(replay_frames(
            session.fence(),
            session.reconciliation_plan(),
            &recovered,
            external_orchestrator,
        )?);
        for mut event in generated_attempt_events {
            event.fence = Some(session.fence().clone());
            replay.push_back(endpoint_session_request::Body::AttemptEvent(event));
        }
        let command_capacity = Arc::new(Semaphore::new(LOCAL_COMMAND_CONCURRENCY_LIMIT));
        let (drain_completion_tx, mut drain_completions) = mpsc::channel(1);
        let mut drain = None;

        self.journal
            .record_connection(ConnectionFact {
                endpoint_id: config.connect.hello.compute_endpoint_id.clone(),
                boot_id: config.boot_id.to_string(),
                connection_generation: config.connect.hello.connection_generation,
                transport_session_id: Some(session.transport_session_id().to_owned()),
                role: config.journal_role,
            })
            .await?;
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => return Err(EndpointRuntimeError::ShutdownRequested),
            result = session.activate_after_reconciliation() => result?,
        }
        self.journal.prune().await?;
        for recovered in replay_commands {
            if let Some(grace) = command_drain_grace(&recovered.command) {
                self.admission_closed = true;
                merge_drain_window(&mut drain, grace, false);
            }
            self.start_command(
                recovered.command,
                command_capacity.clone(),
                recovered.was_running,
            )
            .await?;
        }

        let mut heartbeat = tokio::time::interval(session.heartbeat_interval());
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut drain_poll = tokio::time::interval_at(
            tokio::time::Instant::now() + DRAIN_POLL_INTERVAL,
            DRAIN_POLL_INTERVAL,
        );
        drain_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut journal_prune = tokio::time::interval_at(
            tokio::time::Instant::now() + JOURNAL_PRUNE_INTERVAL,
            JOURNAL_PRUNE_INTERVAL,
        );
        journal_prune.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let credential_expires_unix_ms = session.credential_expires_unix_ms();
        let credential_refresh =
            tokio::time::sleep_until(credential_refresh_deadline(credential_expires_unix_ms));
        tokio::pin!(credential_refresh);
        if let Some(activation) = config.activation.take() {
            activation.send_replace(true);
        }
        // Keep one refresh in flight without blocking transport liveness. The
        // scoped future is dropped on disconnect/shutdown, never detached.
        let mut snapshot_refresh: Option<ApplicationFuture<'static, ()>> = None;
        let mut kubernetes_after_dispatch_id = None;
        let mut readiness =
            readiness::ReadinessFile::activate(external_orchestrator).map_err(|error| {
                EndpointRuntimeError::Application(format!(
                    "readiness could not be published: {error}"
                ))
            })?;
        if drain.is_some() {
            readiness.clear();
        }
        let mut local_drain = false;
        let mut claims = WorkClaims::default();
        loop {
            // Queue durable reports ahead of replacement credit on this
            // ordered stream so the server can release the previous slot.
            if drain.is_none()
                && replay.is_empty()
                && !self.terminal_events.has_changed().unwrap_or(true)
            {
                if let Some(offer) =
                    claims.offer(|| self.application.snapshot(), external_orchestrator)
                {
                    session.send(endpoint_session_request::Body::WorkClaim(WorkClaim {
                        fence: Some(session.fence().clone()),
                        compute_endpoint_backend_id: config
                            .connect
                            .hello
                            .backend
                            .as_ref()
                            .map(|backend| backend.compute_endpoint_backend_id.clone()),
                        kubernetes_after_dispatch_id: kubernetes_after_dispatch_id.clone(),
                        ..offer
                    }))?;
                }
            }
            tokio::select! {
                _ = &mut credential_refresh, if drain.is_none() => {
                    // Credential rotation replaces only the transport session. The
                    // durable connection generation and endpoint-local attempts
                    // remain unchanged and are reconciled on the next stream.
                    match tokio::time::timeout(Duration::from_secs(5), session.close()).await {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => tracing::warn!(
                            %error,
                            "endpoint credential renewal could not close its stream cleanly"
                        ),
                        Err(_) => tracing::warn!(
                            "endpoint credential renewal stream closure timed out"
                        ),
                    }
                    return Err(EndpointRuntimeError::CredentialRefreshRequired {
                        expires_unix_ms: credential_expires_unix_ms,
                    });
                }
                _ = shutdown.cancelled(), if drain.is_none() => {
                    readiness.clear();
                    snapshot_refresh = None;
                    self.admission_closed = true;
                    local_drain = true;
                    merge_drain_window(&mut drain, config.drain_grace, true);
                    spawn_application_drain(
                        self.application.clone(),
                        application_drain_grace(config.drain_grace),
                        drain_completion_tx.clone(),
                    );
                    let mut snapshot = self.application.snapshot();
                    snapshot.repositories.clear();
                    snapshot.authoring_contexts.clear();
                    session.send(endpoint_session_request::Body::Heartbeat(heartbeat_frame(
                        session.fence(),
                        &snapshot,
                        true,
                    )))?;
                }
                _ = heartbeat.tick() => {
                    if snapshot_refresh.is_none() && drain.is_none() {
                        let application = self.application.clone();
                        snapshot_refresh = Some(Box::pin(async move {
                            application.refresh_snapshot().await
                        }));
                    }
                    let mut snapshot = self.application.snapshot();
                    if let Ok(pending_events) = self.journal.pending_event_count().await {
                        snapshot.callback_queue_depth = pending_events;
                    }
                    // Absence means no observation update, not an empty inventory.
                    // Do not renew observation freshness from cached workspace facts.
                    snapshot.repositories.clear();
                    snapshot.authoring_contexts.clear();
                    session.send(endpoint_session_request::Body::Heartbeat(heartbeat_frame(
                        session.fence(),
                        &snapshot,
                        drain.is_some(),
                    )))?;
                    claims.heartbeat_due = true;
                }
                _ = self.application.capacity_released(), if drain.is_none() => {
                    claims.work_due = true;
                }
                refreshed = async { snapshot_refresh.as_mut().unwrap().await }, if snapshot_refresh.is_some() => {
                    snapshot_refresh = None;
                    match refreshed {
                        Ok(()) => {
                            let snapshot = self.application.snapshot();
                            session.send(endpoint_session_request::Body::Heartbeat(heartbeat_frame(
                                session.fence(), &snapshot, drain.is_some(),
                            )))?;
                        }
                        Err(error) => {
                            tracing::warn!(?error, "workspace observation refresh failed; retrying next heartbeat");
                        }
                    }
                }
                completion = drain_completions.recv(), if drain.as_ref().is_some_and(|drain| drain.application_pending) => {
                    let completion = completion.ok_or_else(|| {
                        EndpointRuntimeError::Application(
                            "application drain coordinator stopped".to_owned(),
                        )
                    })?;
                    completion.map_err(application_error)?;
                    if let Some(drain) = drain.as_mut() {
                        drain.application_pending = false;
                    }
                }
                _ = drain_poll.tick(), if drain.is_some() => {
                    if drain.as_ref().is_some_and(|drain| drain.application_pending) {
                        match drain_completions.try_recv() {
                            Ok(completion) => {
                                completion.map_err(application_error)?;
                                if let Some(drain) = drain.as_mut() {
                                    drain.application_pending = false;
                                }
                            }
                            Err(mpsc::error::TryRecvError::Empty) => {}
                            Err(mpsc::error::TryRecvError::Disconnected) => {
                                return Err(EndpointRuntimeError::Application(
                                    "application drain coordinator stopped".to_owned(),
                                ));
                            }
                        }
                    }
                    let progress = self.drain_progress(
                        drain.as_ref().is_some_and(|drain| drain.application_pending),
                    ).await?;
                    if progress.is_complete() {
                        let deadline = drain.as_ref().expect("drain branch requires a window").deadline;
                        if external_orchestrator {
                            session.send(endpoint_session_request::Body::SupervisorRelease(athena_proto::runtime::endpoint::v1::SupervisorRelease { fence: Some(session.fence().clone()) }))?;
                            tokio::time::timeout_at(deadline, async {
                                loop {
                                    let response = session.next().await?;
                                    if matches!(response.body, Some(endpoint_session_response::Body::SupervisorReleased(_))) { return Ok::<_, EndpointRuntimeError>(()); }
                                }
                            }).await.map_err(|_| EndpointRuntimeError::DrainIncomplete("supervisor release acknowledgement timed out".into()))??;
                        }
                        let close_result = await_transport_close(deadline, session.close()).await;
                        self.journal.clear_transport_session().await?;
                        close_result?;
                        self.journal.prune().await?;
                        return Ok(());
                    }
                    if drain.as_ref().is_some_and(|drain| {
                        tokio::time::Instant::now() >= drain.deadline
                    }) {
                        self.journal.clear_transport_session().await?;
                        return Err(EndpointRuntimeError::DrainIncomplete(progress.summary()));
                    }
                }
                _ = journal_prune.tick() => {
                    self.journal.prune().await?;
                }
                _ = async {}, if !replay.is_empty() => {
                    let frame = replay
                        .pop_front()
                        .expect("replay branch requires a frame");
                    session.send_durable(frame).await?;
                }
                terminal_wake = self.terminal_events.changed() => {
                    self.check_terminal_reporting()?;
                    terminal_wake.map_err(|_| EndpointRuntimeError::Application(
                        "terminal event producer stopped".to_owned(),
                    ))?;
                    for event in self.pending_attempt_events(session.fence()).await? {
                        session
                            .send_durable(endpoint_session_request::Body::AttemptEvent(event))
                            .await?;
                    }
                }
                completion = self.command_completions.recv() => {
                    let Some(completion) = completion else {
                        return Err(EndpointRuntimeError::Application(
                            "command completion coordinator stopped".to_owned(),
                        ));
                    };
                    let mut result = completion?;
                    result.fence = Some(session.fence().clone());
                    session.send_durable(endpoint_session_request::Body::CommandResult(result)).await?;
                }
                response = session.next() => {
                    let response = response?;
                    let body = response.body.ok_or_else(|| {
                        EndpointRuntimeError::Protocol("gateway response omitted its body".to_owned())
                    })?;
                    match body {
                        endpoint_session_response::Body::Command(command) => {
                            if drain.is_some() {
                                if local_drain {
                                    tracing::warn!(command_id = %command.command_id, "ignoring in-flight gateway command received during local shutdown drain");
                                    continue;
                                }
                                return Err(EndpointRuntimeError::Protocol(
                                    "gateway issued a command after endpoint admission closed"
                                        .to_owned(),
                                ));
                            }
                            let command_drain = command_drain_grace(&command);
                            self.accept_command(&session, command, command_capacity.clone()).await?;
                            if let Some(grace) = command_drain {
                                readiness.clear();
                                local_drain = false;
                                self.admission_closed = true;
                                merge_drain_window(&mut drain, grace, false);
                            }
                        }
                        endpoint_session_response::Body::CommandAcceptedAck(_) => {}
                        endpoint_session_response::Body::CommandResultAck(ack) => {
                            validate_durable_ack(ack.disposition)?;
                            self.journal
                                .acknowledge_command(ack.command_id.clone(), ack.result_id)
                                .await?;
                            self.application
                                .command_result_acknowledged(ack.command_id.clone())
                                .await
                                .map_err(application_error)?;
                            self.active_commands.lock().await.remove(&ack.command_id);
                        }
                        endpoint_session_response::Body::AttemptEventAck(ack) => {
                            validate_durable_ack(ack.disposition)?;
                            self.journal.acknowledge_event(ack.event_id).await?;
                        }
                        endpoint_session_response::Body::WorkAvailable(_) => claims.work_due = true,
                        endpoint_session_response::Body::WorkAssignments(assignments) => {
                            claims.in_flight = false;
                            kubernetes_after_dispatch_id = assignments.kubernetes_next_dispatch_id;
                            if drain.is_some() && !assignments.assignments.is_empty() && !local_drain {
                                return Err(EndpointRuntimeError::Protocol(
                                    "gateway assigned work after endpoint drain".to_owned(),
                                ));
                            }
                            for dispatch_id in assignments.cancel_dispatch_ids {
                                self.application
                                    .cancel_dispatch(dispatch_id)
                                    .await
                                    .map_err(application_error)?;
                            }
                            if drain.is_none() {
                                for assignment in assignments.assignments {
                                    self.application
                                        .accept_assignment(assignment)
                                        .await
                                        .map_err(application_error)?;
                                }
                                self.application.reconcile_kubernetes(assignments.kubernetes_dispatches).await.map_err(application_error)?;
                            } else if !assignments.assignments.is_empty() {
                                tracing::warn!(count = assignments.assignments.len(), "ignoring in-flight work assignments received during local shutdown drain");
                            }
                        }
                        endpoint_session_response::Body::Drain(request) => {
                            readiness.clear();
                            local_drain = false;
                            let grace = Duration::from_secs(u64::from(request.grace_seconds));
                            self.admission_closed = true;
                            if drain.is_none() {
                                merge_drain_window(&mut drain, grace, true);
                                spawn_application_drain(
                                    self.application.clone(),
                                    application_drain_grace(grace),
                                    drain_completion_tx.clone(),
                                );
                            } else {
                                merge_drain_window(&mut drain, grace, false);
                            }
                        }
                        endpoint_session_response::Body::SupervisorReleased(_)
                        | endpoint_session_response::Body::HelloAck(_)
                        | endpoint_session_response::Body::ReconcilePlan(_)
                        | endpoint_session_response::Body::ReconcileActivated(_) => {
                            return Err(EndpointRuntimeError::Protocol(
                                "gateway repeated a handshake frame".to_owned(),
                            ));
                        }
                    }
                }
            }
        }
    }

    async fn accept_command(
        &self,
        session: &crate::endpoint_transport::EndpointSessionHandle,
        command: EndpointCommand,
        command_capacity: Arc<Semaphore>,
    ) -> Result<(), EndpointRuntimeError> {
        if command.target_connection_generation != session.fence().connection_generation {
            return Err(EndpointRuntimeError::Protocol(
                "command targeted another connection generation".to_owned(),
            ));
        }
        let command_id = Uuid::parse_str(&command.command_id)
            .map_err(|_| EndpointRuntimeError::Protocol("command_id is not a UUID".to_owned()))?;
        let computed_digest = endpoint_command_payload_digest(&command);
        if command.payload_digest.as_slice() != computed_digest.as_slice() {
            return Err(EndpointRuntimeError::Protocol(format!(
                "command {command_id} payload digest differs"
            )));
        }
        let digest_hex = hex_encode(&computed_digest);
        self.journal
            .accept_command(
                command.command_id.clone(),
                digest_hex,
                session.fence().compute_endpoint_id.clone(),
                session.fence().connection_generation,
            )
            .await?;
        session.send(endpoint_session_request::Body::CommandAccepted(
            CommandAccepted {
                fence: Some(session.fence().clone()),
                command_id: command.command_id.clone(),
                payload_digest: computed_digest.to_vec(),
            },
        ))?;
        self.start_command(command, command_capacity, false).await
    }

    async fn start_command(
        &self,
        command: EndpointCommand,
        command_capacity: Arc<Semaphore>,
        was_running: bool,
    ) -> Result<(), EndpointRuntimeError> {
        {
            let mut active_commands = self.active_commands.lock().await;
            if !active_commands.insert(command.command_id.clone()) {
                // The original execution may still be running, or its durable
                // result may be awaiting an ACK. Acceptance is idempotent and
                // the original execution/result remains the sole owner.
                return Ok(());
            }
        }

        let journal = self.journal.clone();
        let application = self.application.clone();
        let completion_tx = self.command_completion_tx.clone();
        tokio::spawn(async move {
            let _permit = if command_is_control(&command) {
                None
            } else {
                match command_capacity.acquire_owned().await {
                    Ok(permit) => Some(permit),
                    Err(_) => {
                        let _ = completion_tx
                            .send(Err(EndpointRuntimeError::Application(
                                "command execution coordinator stopped".to_owned(),
                            )))
                            .await;
                        return;
                    }
                }
            };
            match journal
                .mark_command_running(command.command_id.clone())
                .await
            {
                Ok(CommandStartDisposition::Started) => {}
                Ok(CommandStartDisposition::AlreadyTerminal) => return,
                Err(error) => {
                    let _ = completion_tx.send(Err(error.into())).await;
                    return;
                }
            }
            if let Some(endpoint_command::Payload::Cancel(cancel)) = command.payload.as_ref() {
                let cancelled_result = cancelled_command_result(cancel);
                match journal
                    .cancel_pending_command(
                        &cancel.target_command_id,
                        &cancelled_result.result_id,
                        cancelled_result.encode_to_vec(),
                    )
                    .await
                {
                    Ok(PendingCommandCancellationDisposition::CancelledNow) => {
                        if completion_tx.send(Ok(cancelled_result)).await.is_err() {
                            return;
                        }
                    }
                    Ok(
                        PendingCommandCancellationDisposition::AlreadyCancelled
                        | PendingCommandCancellationDisposition::NotPending,
                    ) => {}
                    Err(error) => {
                        let _ = completion_tx.send(Err(error.into())).await;
                        return;
                    }
                }
            }
            // A RUNNING receipt proves the prior process crossed the durable
            // point of no return. Only operations with an exact idempotency
            // mechanism may execute again; all others complete with an
            // explicit ambiguity outcome and never repeat the side effect.
            let outcome = if was_running
                && command_crash_replay_policy(&command) == CrashReplayPolicy::CompleteAmbiguous
            {
                ambiguous_command_outcome()
            } else if command.deadline_unix_ms > 0 && command.deadline_unix_ms <= unix_time_millis()
            {
                command_result::Outcome::Failure(known_failure(
                    FailureKind::Unavailable,
                    "deadline_exceeded",
                    "endpoint command deadline elapsed before execution",
                    false,
                ))
            } else {
                match application.handle_command(command.clone()).await {
                    Ok(outcome) => outcome,
                    Err(error) => {
                        command_result::Outcome::Failure(endpoint_application_failure(error))
                    }
                }
            };
            // The stored result deliberately omits a transport fence. Every
            // replay is rebound to the newly admitted session before send.
            let result = CommandResult {
                fence: None,
                command_id: command.command_id,
                result_id: Uuid::new_v4().to_string(),
                outcome: Some(outcome),
            };
            let completion = journal
                .complete_command(
                    result.command_id.clone(),
                    result.result_id.clone(),
                    result.encode_to_vec(),
                )
                .await
                .map(|()| result)
                .map_err(EndpointRuntimeError::from);
            let _ = completion_tx.send(completion).await;
        });
        Ok(())
    }

    pub(crate) fn check_terminal_reporting(&mut self) -> Result<(), EndpointRuntimeError> {
        self.terminal_events
            .borrow_and_update()
            .clone()
            .map_err(application_error)
    }

    /// Check reporting even when shutdown happens without a live transport.
    /// The sticky status cannot block cleanup or disappear behind a later wake.
    pub async fn drain_application(&mut self, grace: Duration) -> Result<(), EndpointRuntimeError> {
        self.admission_closed = true;
        let result = tokio::time::timeout(grace, self.application.begin_drain(grace))
            .await
            .map_err(|_| {
                EndpointRuntimeError::DrainIncomplete(
                    "endpoint cleanup exceeded its deadline".to_owned(),
                )
            })
            .and_then(|result| result.map_err(application_error));
        if let Err(error) = self.check_terminal_reporting() {
            if let Err(drain_error) = result {
                tracing::warn!(%drain_error, "endpoint drain also failed");
            }
            return Err(error);
        }
        result
    }

    async fn drain_progress(
        &self,
        application_pending: bool,
    ) -> Result<DrainProgress, EndpointRuntimeError> {
        let recovered = self.journal.recover().await?;
        let snapshot = self.application.snapshot();
        Ok(DrainProgress {
            commands: recovered.commands.len(),
            events: recovered.events.len(),
            resources: recovered
                .resources
                .len()
                .saturating_add(recovered.pending_launches.len()),
            active_attempts: snapshot.active_attempts.len(),
            queued_terminal_events: usize::from(self.terminal_events.has_changed().map_err(
                |_| EndpointRuntimeError::Application("terminal event producer stopped".to_owned()),
            )?),
            queued_command_completions: self.command_completions.len(),
            application_pending,
        })
    }

    async fn pending_attempt_events(
        &self,
        fence: &athena_proto::runtime::endpoint::v1::SessionFence,
    ) -> Result<Vec<AttemptEvent>, EndpointRuntimeError> {
        self.journal
            .recover()
            .await?
            .events
            .into_iter()
            .map(|pending| {
                let mut event =
                    AttemptEvent::decode(pending.event_bytes.as_slice()).map_err(|error| {
                        EndpointRuntimeError::Recovery(format!(
                            "attempt event outbox is corrupt: {error}"
                        ))
                    })?;
                event.fence = Some(fence.clone());
                Ok(event)
            })
            .collect()
    }
}

impl EndpointRuntime {
    async fn apply_reconciliation(
        &self,
        plan: &athena_proto::runtime::endpoint::v1::ReconcilePlan,
        recovered: &RecoverySnapshot,
        local_attempts: &[ActiveAttempt],
        endpoint_id: &str,
        connection_generation: u64,
        recovery_mode: AttemptRecoveryMode,
    ) -> Result<(Vec<RecoveredCommandExecution>, Vec<AttemptEvent>), EndpointRuntimeError> {
        if let Some(connection) = &recovered.connection {
            if connection.endpoint_id != endpoint_id {
                return Err(EndpointRuntimeError::Recovery(
                    "local recovery facts belong to another endpoint".to_owned(),
                ));
            }
            if connection.connection_generation != connection_generation {
                return Err(EndpointRuntimeError::Recovery(
                    "local recovery facts belong to another connection generation".to_owned(),
                ));
            }
            if recovered
                .resources
                .iter()
                .any(|resource| resource.execution_generation != connection.connection_generation)
            {
                return Err(EndpointRuntimeError::Recovery(
                    "local resource generation does not match its durable connection fact"
                        .to_owned(),
                ));
            }
        } else if !recovered.resources.is_empty() || !local_attempts.is_empty() {
            return Err(EndpointRuntimeError::Recovery(
                "local resources have no durable endpoint connection fact".to_owned(),
            ));
        }
        let pending_events = pending_attempt_events(recovered)?;
        let resources = recovered
            .resources
            .iter()
            .filter_map(|resource| {
                let owner = resource.owner.attempt()?;
                Some((
                    (owner.attempt_id.as_str(), owner.dispatch_id.as_str()),
                    resource,
                ))
            })
            .collect::<BTreeMap<_, _>>();
        let attempts = local_attempts
            .iter()
            .map(|attempt| {
                (
                    (
                        attempt.execution_attempt_id.as_str(),
                        attempt.dispatch_id.as_str(),
                    ),
                    attempt,
                )
            })
            .collect::<BTreeMap<_, _>>();
        if attempts.len() != local_attempts.len() {
            return Err(EndpointRuntimeError::Recovery(
                "local recovery snapshot repeated an active attempt".to_owned(),
            ));
        }
        let mut seen_attempts = BTreeSet::new();
        let mut attempt_actions = Vec::with_capacity(plan.attempts.len());
        for action in &plan.attempts {
            let key = (
                action.execution_attempt_id.as_str(),
                action.dispatch_id.as_str(),
            );
            if !seen_attempts.insert(key) {
                return Err(EndpointRuntimeError::Recovery(
                    "reconciliation repeated an attempt".to_owned(),
                ));
            }
            let local = attempts.get(&key).ok_or_else(|| {
                EndpointRuntimeError::Recovery(format!(
                    "server reconciled unknown local attempt {}",
                    action.execution_attempt_id
                ))
            })?;
            let resource = resources.get(&key).copied();
            let event_state = pending_events.get(&(key.0.to_owned(), key.1.to_owned()));
            let disposition = AttemptReconcileDisposition::try_from(action.disposition)
                .ok()
                .filter(|disposition| {
                    matches!(
                        disposition,
                        AttemptReconcileDisposition::Continue
                            | AttemptReconcileDisposition::Cancel
                            | AttemptReconcileDisposition::Stale
                    )
                })
                .ok_or_else(|| {
                    EndpointRuntimeError::Recovery(
                        "reconciliation attempt disposition is invalid".to_owned(),
                    )
                })?;
            let attempt_fence = match disposition {
                AttemptReconcileDisposition::Continue | AttemptReconcileDisposition::Cancel => {
                    // Stale cleanup may already have removed the resource before
                    // a crash interrupted acknowledgement of its pending events.
                    if recovery_mode == AttemptRecoveryMode::FreshProcess
                        && resource.is_none()
                        && !event_state.is_some_and(|state| state.terminal)
                    {
                        return Err(EndpointRuntimeError::Recovery(format!(
                            "fresh-process recovery omitted durable resource for attempt {}",
                            action.execution_attempt_id
                        )));
                    }
                    let fence = action.attempt_fence.clone().ok_or_else(|| {
                        EndpointRuntimeError::Recovery(format!(
                            "reconciled attempt {} omitted its fresh capability",
                            action.execution_attempt_id
                        ))
                    })?;
                    validate_recovered_attempt_fence(action, local, &fence)?;
                    Some(fence)
                }
                AttemptReconcileDisposition::Stale => {
                    if action.attempt_fence.is_some() {
                        return Err(EndpointRuntimeError::Recovery(format!(
                            "stale attempt {} carried a recovery capability",
                            action.execution_attempt_id
                        )));
                    }
                    None
                }
                AttemptReconcileDisposition::Unspecified => unreachable!("validated above"),
            };
            attempt_actions.push((
                disposition,
                resource.cloned(),
                (*local).clone(),
                attempt_fence,
                event_state
                    .map(|state| state.event_ids.clone())
                    .unwrap_or_default(),
                event_state
                    .map(|state| state.killed_event_ids.clone())
                    .unwrap_or_default(),
                event_state.is_some_and(|state| state.terminal),
                event_state.and_then(|state| state.event_delivery_diagnostic.clone()),
            ));
        }
        if seen_attempts.len() != attempts.len() {
            return Err(EndpointRuntimeError::Recovery(
                "reconciliation omitted a local active attempt".to_owned(),
            ));
        }

        let commands = recovered
            .commands
            .iter()
            .map(|command| (command.command_id.as_str(), command))
            .collect::<BTreeMap<_, _>>();
        let mut seen_commands = BTreeSet::new();
        let mut replay_commands = Vec::new();
        let mut acknowledged_commands = Vec::new();
        for action in &plan.commands {
            if !seen_commands.insert(action.command_id.as_str()) {
                return Err(EndpointRuntimeError::Recovery(
                    "reconciliation repeated a command".to_owned(),
                ));
            }
            let command = commands.get(action.command_id.as_str()).ok_or_else(|| {
                EndpointRuntimeError::Recovery(format!(
                    "server reconciled unknown local command {}",
                    action.command_id
                ))
            })?;
            match CommandReconcileDisposition::try_from(action.disposition) {
                Ok(CommandReconcileDisposition::Replay)
                    if matches!(command.status.as_str(), "accepted" | "running") =>
                {
                    if command.endpoint_id != endpoint_id
                        || command.connection_generation != connection_generation
                    {
                        return Err(EndpointRuntimeError::Recovery(format!(
                            "command {} replay crossed its endpoint generation fence",
                            command.command_id
                        )));
                    }
                    let redelivered = action.command.clone().ok_or_else(|| {
                        EndpointRuntimeError::Recovery(format!(
                            "command {} replay omitted its server-owned body",
                            command.command_id
                        ))
                    })?;
                    replay_commands.push(RecoveredCommandExecution {
                        command: validate_recovered_command(command, redelivered)?,
                        was_running: command.status == "running",
                    });
                }
                Ok(CommandReconcileDisposition::WaitForResult)
                    if command.status == "completed"
                        && command.result_id.is_some()
                        && command.result_bytes.is_some()
                        && action.command.is_none() => {}
                Ok(
                    CommandReconcileDisposition::ResultAcknowledged
                    | CommandReconcileDisposition::Stale,
                ) if action.command.is_none() => {
                    acknowledged_commands.push(action.command_id.clone());
                }
                _ => {
                    return Err(EndpointRuntimeError::Recovery(format!(
                        "command {} reconciliation does not match local phase",
                        action.command_id
                    )))
                }
            }
        }
        if seen_commands.len() != commands.len() {
            return Err(EndpointRuntimeError::Recovery(
                "reconciliation omitted a local command".to_owned(),
            ));
        }
        let local_events = recovered
            .events
            .iter()
            .map(|event| event.event_id.as_str())
            .collect::<BTreeSet<_>>();
        let replay_events = plan
            .replay_attempt_event_ids
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        if !replay_events.is_subset(&local_events) {
            return Err(EndpointRuntimeError::Recovery(
                "reconciliation requested an unknown attempt event".to_owned(),
            ));
        }
        let mut acknowledged_events = local_events
            .difference(&replay_events)
            .map(|event_id| (*event_id).to_owned())
            .collect::<BTreeSet<_>>();
        let mut generated_attempt_events = Vec::new();

        // A malformed plan must have no local side effects. Once the complete
        // plan is validated, every operation below is idempotent and may be
        // safely retried after an endpoint crash or another reconnect.
        if recovery_mode == AttemptRecoveryMode::FreshProcess {
            for pending in recovered.pending_launches.clone() {
                self.application
                    .cleanup_pending_launch(pending)
                    .await
                    .map_err(application_error)?;
            }
            if !self.journal.recover().await?.pending_launches.is_empty() {
                return Err(EndpointRuntimeError::Recovery(
                    "pending physical launches remained after cleanup".to_owned(),
                ));
            }
        }
        for (
            disposition,
            resource,
            local,
            attempt_fence,
            event_ids,
            killed_event_ids,
            terminal_pending,
            event_delivery_diagnostic,
        ) in attempt_actions
        {
            if disposition == AttemptReconcileDisposition::Cancel {
                let killed_event_ids = killed_event_ids.into_iter().collect::<BTreeSet<_>>();
                if killed_event_ids.is_empty() {
                    generated_attempt_events.push(
                        persist_attempt_event_draft(
                            &self.journal,
                            &AttemptEventDraft {
                                event_id: Uuid::new_v4().to_string(),
                                attempt: attempt_fence.expect("validated Cancel capability"),
                                event: attempt_event::Event::Killed(AttemptKilled {
                                    reason: "server_cancelled".to_owned(),
                                    event_delivery_diagnostic,
                                }),
                            },
                        )
                        .await?,
                    );
                }
                match recovery_mode {
                    AttemptRecoveryMode::FreshProcess => {
                        if let Some(resource) = resource {
                            self.application
                                .cleanup_recovered(resource)
                                .await
                                .map_err(application_error)?;
                        }
                    }
                    AttemptRecoveryMode::LiveReconnect => {
                        self.application
                            .discard_live(local.dispatch_id)
                            .await
                            .map_err(application_error)?;
                    }
                }
                acknowledged_events.extend(
                    event_ids
                        .into_iter()
                        .filter(|event_id| !killed_event_ids.contains(event_id)),
                );
                continue;
            }
            match (recovery_mode, disposition, terminal_pending) {
                (
                    AttemptRecoveryMode::FreshProcess,
                    AttemptReconcileDisposition::Continue,
                    false,
                ) => {
                    let attempt = attempt_fence.expect("validated Continue capability");
                    generated_attempt_events.push(
                        persist_attempt_event_draft(
                            &self.journal,
                            &AttemptEventDraft {
                                event_id: Uuid::new_v4().to_string(),
                                attempt,
                                event: attempt_event::Event::Failed(AttemptFailed {
                                    failure: Some(known_failure(
                                        FailureKind::Unavailable,
                                        "endpoint_restarted",
                                        "the endpoint process restarted; the attempt cannot reuse \
                                         its previous worker credentials",
                                        true,
                                    )),
                                    traceback: String::new(),
                                    event_delivery_diagnostic: None,
                                }),
                            },
                        )
                        .await?,
                    );
                    self.application
                        .cleanup_recovered(
                            resource.expect("fresh recovery validated a durable resource"),
                        )
                        .await
                        .map_err(application_error)?;
                }
                (
                    AttemptRecoveryMode::FreshProcess,
                    AttemptReconcileDisposition::Continue,
                    true,
                ) => {
                    if let Some(resource) = resource {
                        self.application
                            .cleanup_recovered(resource)
                            .await
                            .map_err(application_error)?;
                    }
                }
                (AttemptRecoveryMode::FreshProcess, AttemptReconcileDisposition::Stale, _) => {
                    if let Some(resource) = resource {
                        self.application
                            .cleanup_recovered(resource)
                            .await
                            .map_err(application_error)?;
                    }
                    acknowledged_events.extend(event_ids);
                }
                (
                    AttemptRecoveryMode::LiveReconnect,
                    AttemptReconcileDisposition::Continue,
                    false,
                ) => {
                    self.application
                        .continue_live(local)
                        .await
                        .map_err(application_error)?;
                }
                (
                    AttemptRecoveryMode::LiveReconnect,
                    AttemptReconcileDisposition::Continue,
                    true,
                ) => {
                    self.application
                        .discard_live(local.dispatch_id)
                        .await
                        .map_err(application_error)?;
                }
                (AttemptRecoveryMode::LiveReconnect, AttemptReconcileDisposition::Stale, _) => {
                    self.application
                        .discard_live(local.dispatch_id)
                        .await
                        .map_err(application_error)?;
                    acknowledged_events.extend(event_ids);
                }
                (
                    _,
                    AttemptReconcileDisposition::Cancel | AttemptReconcileDisposition::Unspecified,
                    _,
                ) => {
                    unreachable!("validated above")
                }
            }
        }
        if recovery_mode == AttemptRecoveryMode::FreshProcess {
            self.application
                .cleanup_fresh_process_execution_state()
                .await
                .map_err(application_error)?;
        }
        for command_id in acknowledged_commands {
            self.application
                .command_result_acknowledged(command_id.clone())
                .await
                .map_err(application_error)?;
            self.journal.retire_command(command_id.clone()).await?;
            self.active_commands.lock().await.remove(&command_id);
        }
        for acknowledged in acknowledged_events {
            self.journal.acknowledge_event(acknowledged).await?;
        }
        Ok((replay_commands, generated_attempt_events))
    }
}

async fn await_transport_close(
    deadline: tokio::time::Instant,
    close: impl Future<Output = Result<(), EndpointTransportError>>,
) -> Result<(), EndpointRuntimeError> {
    tokio::time::timeout_at(deadline, close)
        .await
        .map_err(|_| {
            EndpointRuntimeError::DrainIncomplete(
                "gateway session cleanup remained pending".to_owned(),
            )
        })??;
    Ok(())
}

fn spawn_application_drain(
    application: Arc<dyn EndpointRuntimeApplication>,
    grace: Duration,
    completion: mpsc::Sender<Result<(), EndpointApplicationError>>,
) {
    tokio::spawn(async move {
        let result = tokio::time::timeout(grace, application.begin_drain(grace))
            .await
            .unwrap_or_else(|_| {
                Err(EndpointApplicationError::known_unavailable(
                    "endpoint_drain_deadline",
                    "endpoint application exceeded its absolute drain deadline",
                ))
            });
        let _ = completion.send(result).await;
    });
}

fn application_error(error: EndpointApplicationError) -> EndpointRuntimeError {
    EndpointRuntimeError::Application(error.to_string())
}

#[cfg(test)]
#[path = "endpoint_runtime/tests.rs"]
mod tests;
