//! Concrete endpoint execution composition.
//!
//! The server remains authoritative for attempts, placement, resource
//! allocation, and durable terminal state. This module owns only physical
//! endpoint effects: child processes, containers, Kubernetes Jobs,
//! supervisor failure delivery, and cleanup.

mod bundle;
mod containers;
mod kubernetes;
mod process;
mod recovery;
mod validation;
mod worker_environment;

use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, RwLock,
    },
    time::Duration,
};

use athena_core_control::{discovery_model::ExecutionBackend, FailureKind};
use athena_proto::{
    execution::v1::ExecutionBackend as ProtoExecutionBackend,
    runtime::endpoint::v1::{
        attempt_event, attempt_launch, command_result, endpoint_command, ActiveAttempt,
        AttemptAssignment, AttemptFence, AttemptKilled, AttemptResourceCreated, EmptyCommandResult,
        EndpointCommand,
    },
};
use futures_util::StreamExt;
use tokio::sync::{watch, Mutex};
use tokio_util::sync::CancellationToken;
use tracing::{error, warn};
use uuid::Uuid;

use crate::failure_projection::attempt_application_failure;
use crate::{
    endpoint_application::{EndpointCommandHandler, ExecutionWorktree},
    endpoint_runtime::{
        persist_attempt_event_draft, AttemptEventDraft, EndpointApplicationError,
        EndpointRuntimeApplication, EndpointRuntimeSnapshot,
    },
    journal::{EndpointJournal, ManagedResource, ManagedResourceIdentity, PendingLaunch},
    lifecycle::{AttemptIdentity, ProcessLaunch, ResourceSupervisor, PROCESS_TERMINATION_GRACE},
};

#[cfg(test)]
use crate::journal::ManagedResourceKind;
pub use bundle::materialize_code_bundle;
use containers::{launch_docker, ContainerExecutionConfig};
use validation::{require_text, require_uuid, validate_environment_name, worker_command};

const TEARDOWN_RETRY_DELAY: Duration = Duration::from_millis(100);
const TEARDOWN_ATTEMPTS: usize = 3;
const PROCESS_CLEANUP_MARGIN: Duration = Duration::from_secs(1);
const ATHENA_WORKSPACE_ENV: &str = "ATHENA_WORKSPACE";

fn worker_loss(code: &str, message: impl Into<String>) -> EndpointApplicationError {
    // Only FinishAttempt establishes a worker's semantic outcome. An observed
    // exit or disappearance can have partial effects and is eligible for the
    // server's existing system retry budget. Durable completion/cancellation wins
    // over this supervisor report at settlement.
    EndpointApplicationError::outcome_unknown(FailureKind::Unavailable, code, message, true)
}

fn execution_backend(value: i32) -> Result<ExecutionBackend, EndpointApplicationError> {
    match ProtoExecutionBackend::try_from(value) {
        Ok(ProtoExecutionBackend::Process) => Ok(ExecutionBackend::Process),
        Ok(ProtoExecutionBackend::Docker) => Ok(ExecutionBackend::Docker),
        Ok(ProtoExecutionBackend::Kubernetes) => Ok(ExecutionBackend::Kubernetes),
        Ok(ProtoExecutionBackend::Unspecified) | Err(_) => {
            Err(EndpointApplicationError::known_invalid_argument(
                "invalid_assignment",
                "assignment backend is invalid",
            ))
        }
    }
}

#[derive(Debug, Clone)]
pub struct BackendExecutionConfig {
    pub backend: ExecutionBackend,
    pub lane_limit: u32,
}

#[derive(Debug, Clone)]
pub struct EndpointExecutionConfig {
    pub compute_endpoint_id: String,
    pub connection_generation: u64,
    pub endpoint_version: String,
    /// Canonical public gRPC authority for the BlockWorker and Run services.
    pub server_endpoint: String,
    pub state_dir: PathBuf,
    pub max_inflight_attempts: u32,
    pub backends: BTreeMap<String, BackendExecutionConfig>,
    pub docker_host: Option<String>,
    pub kubernetes_namespace: String,
}

impl EndpointExecutionConfig {
    pub fn validate(&self) -> Result<(), EndpointApplicationError> {
        require_uuid(&self.compute_endpoint_id, "compute_endpoint_id")?;
        if self.connection_generation == 0 {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_execution_config",
                "connection_generation must be positive",
            ));
        }
        if self.endpoint_version.trim().is_empty()
            || self.server_endpoint.trim().is_empty()
            || !self.state_dir.is_absolute()
        {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_execution_config",
                "endpoint version, server endpoint, and an absolute state directory are required",
            ));
        }
        if self
            .backends
            .iter()
            .any(|(id, config)| Uuid::parse_str(id).is_err() || config.lane_limit == 0)
        {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_execution_config",
                "backend IDs, kinds, and lane limits must be explicit",
            ));
        }
        let has_docker = self
            .backends
            .values()
            .any(|backend| backend.backend == ExecutionBackend::Docker);
        if has_docker != self.docker_host.is_some() {
            return Err(EndpointApplicationError::known_failed_precondition(
                "invalid_execution_config",
                "Docker execution requires exactly one resolved local Docker host",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct ActiveExecution {
    assignment: AttemptAssignment,
    backend: ExecutionBackend,
    resource: Option<ManagedResource>,
    execution_worktree: Option<ExecutionWorktree>,
    cancellation: CancellationToken,
    finishing: bool,
    terminal_durable: bool,
    teardown_lock: Arc<Mutex<()>>,
}

#[derive(Debug, Default)]
struct ExecutionSnapshot {
    attempts: BTreeMap<String, ActiveAttempt>,
    backend_counts: BTreeMap<String, u32>,
    callback_queue_depth: u32,
}

/// One composition root for workspace commands and physical execution.
#[derive(Clone)]
pub struct RustEndpointApplication {
    config: EndpointExecutionConfig,
    commands: Option<Arc<EndpointCommandHandler>>,
    journal: EndpointJournal,
    supervisor: ResourceSupervisor,
    active: Arc<Mutex<HashMap<String, ActiveExecution>>>,
    kubernetes_cleanups: Arc<Mutex<HashMap<String, CancellationToken>>>,
    kubernetes_inventory: Arc<Mutex<kubernetes::InventoryScan>>,
    execution_snapshot: Arc<RwLock<ExecutionSnapshot>>,
    capacity_released: Arc<tokio::sync::Notify>,
    workspace_snapshot: Arc<RwLock<EndpointRuntimeSnapshot>>,
    terminal_tx: watch::Sender<Result<(), EndpointApplicationError>>,
    draining: Arc<AtomicBool>,
}

impl std::fmt::Debug for RustEndpointApplication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RustEndpointApplication")
    }
}

impl RustEndpointApplication {
    pub fn new(
        config: EndpointExecutionConfig,
        commands: Option<Arc<EndpointCommandHandler>>,
        journal: EndpointJournal,
        supervisor: ResourceSupervisor,
        workspace_snapshot: EndpointRuntimeSnapshot,
        terminal_tx: watch::Sender<Result<(), EndpointApplicationError>>,
    ) -> Result<Arc<Self>, EndpointApplicationError> {
        config.validate()?;
        Ok(Arc::new(Self {
            config,
            commands,
            journal,
            supervisor,
            active: Arc::new(Mutex::new(HashMap::new())),
            kubernetes_cleanups: Arc::new(Mutex::new(HashMap::new())),
            kubernetes_inventory: Arc::new(Mutex::new(kubernetes::InventoryScan::default())),
            execution_snapshot: Arc::new(RwLock::new(ExecutionSnapshot::default())),
            capacity_released: Arc::default(),
            workspace_snapshot: Arc::new(RwLock::new(workspace_snapshot)),
            terminal_tx,
            draining: Arc::new(AtomicBool::new(false)),
        }))
    }

    pub async fn refresh_workspace_snapshot(&self) -> Result<(), EndpointApplicationError> {
        let Some(commands) = &self.commands else {
            return Ok(());
        };
        let cancellation = CancellationToken::new();
        let snapshot = commands.snapshot(&cancellation).await?;
        *self
            .workspace_snapshot
            .write()
            .expect("workspace snapshot lock poisoned") = snapshot;
        Ok(())
    }

    async fn accept(&self, assignment: AttemptAssignment) -> ApplicationResult<()> {
        if self.draining.load(Ordering::Acquire) {
            return Err(EndpointApplicationError::known_unavailable(
                "endpoint_draining",
                "endpoint is draining and accepts no attempts",
            ));
        }
        let (attempt, backend) = self.validate_assignment(&assignment)?;
        let dispatch_id = attempt.dispatch_id.clone();
        {
            let mut active = self.active.lock().await;
            if let Some(existing) = active.get(&dispatch_id) {
                if existing.assignment == assignment {
                    return Ok(());
                }
                return Err(EndpointApplicationError::known_conflict(
                    "assignment_conflict",
                    format!("dispatch {dispatch_id} was assigned with different contents"),
                ));
            }
            self.ensure_credit(&active, &assignment, backend)?;
            let cancellation = CancellationToken::new();
            active.insert(
                dispatch_id.clone(),
                ActiveExecution {
                    assignment: assignment.clone(),
                    backend,
                    resource: None,
                    execution_worktree: None,
                    cancellation,
                    finishing: false,
                    terminal_durable: false,
                    teardown_lock: Arc::new(Mutex::new(())),
                },
            );
            self.rebuild_execution_snapshot(&active);
        }

        let application = self.clone();
        tokio::spawn(async move {
            if let Err(failure) = application.launch_assignment(assignment).await {
                let message = failure.message.clone();
                if let Err(delivery) = application
                    .finish_dispatch(
                        &dispatch_id,
                        attempt_event::Event::Failed(attempt_application_failure(failure)),
                    )
                    .await
                {
                    error!(%dispatch_id, error = %delivery, launch_error = %message, "attempt launch failure could not be delivered");
                }
            }
        });
        Ok(())
    }

    fn validate_assignment(
        &self,
        assignment: &AttemptAssignment,
    ) -> Result<(AttemptFence, ExecutionBackend), EndpointApplicationError> {
        let attempt = assignment.attempt.clone().ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_assignment",
                "attempt assignment omitted its fence",
            )
        })?;
        require_uuid(
            &attempt.execution_attempt_id,
            "attempt.execution_attempt_id",
        )?;
        require_uuid(&assignment.run_id, "run_id")?;
        require_uuid(
            &attempt.compute_endpoint_backend_id,
            "attempt.compute_endpoint_backend_id",
        )?;
        require_uuid(&attempt.dispatch_id, "attempt.dispatch_id")?;
        require_text(&attempt.dispatch_token, "attempt.dispatch_token")?;
        require_text(&assignment.node_id, "node_id")?;
        let code_ref = assignment.code_ref.as_ref().ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_assignment",
                "assignment omitted its exact code ref",
            )
        })?;
        require_text(&code_ref.repo_url, "code_ref.repo_url")?;
        require_text(&code_ref.commit_sha, "code_ref.commit_sha")?;
        let executable = assignment.executable.as_ref().ok_or_else(|| {
            EndpointApplicationError::known_invalid_argument(
                "invalid_assignment",
                "assignment omitted its executable descriptor",
            )
        })?;
        require_text(&executable.language, "executable.language")?;
        if !athena_proto::block_worker::supports_language(&executable.language) {
            return Err(EndpointApplicationError::known_failed_precondition(
                "block_worker_unavailable",
                format!(
                    "no typed {} BlockWorker runtime is available",
                    executable.language
                ),
            ));
        }
        for item in &assignment.environment {
            validate_environment_name(&item.name)?;
        }
        let backend = execution_backend(assignment.backend)?;
        if backend == ExecutionBackend::Process {
            require_uuid(
                assignment.workspace_id.as_deref().ok_or_else(|| {
                    EndpointApplicationError::known_invalid_argument(
                        "invalid_assignment",
                        "process assignment omitted its workspace",
                    )
                })?,
                "workspace_id",
            )?;
        }
        let declared = self
            .config
            .backends
            .get(&attempt.compute_endpoint_backend_id)
            .ok_or_else(|| {
                EndpointApplicationError::known_invalid_argument(
                    "unknown_backend",
                    "assignment targeted an undeclared endpoint backend",
                )
            })?;
        if declared.backend != backend {
            return Err(EndpointApplicationError::known_failed_precondition(
                "backend_mismatch",
                "assignment backend does not match its endpoint backend ID",
            ));
        }
        let launch = assignment
            .launch
            .as_ref()
            .and_then(|launch| launch.backend.as_ref());
        let allocation = assignment
            .resource_allocation
            .as_ref()
            .and_then(|allocation| allocation.backend.as_ref());
        let exact = matches!(
            (backend, launch, allocation),
            (
                ExecutionBackend::Process,
                Some(attempt_launch::Backend::Process(_)),
                Some(athena_proto::runtime::endpoint::v1::resource_allocation::Backend::Process(_))
            ) | (
                ExecutionBackend::Docker,
                Some(attempt_launch::Backend::Docker(_)),
                Some(athena_proto::runtime::endpoint::v1::resource_allocation::Backend::Docker(_))
            ) | (
                ExecutionBackend::Kubernetes,
                Some(attempt_launch::Backend::Kubernetes(_)),
                Some(
                    athena_proto::runtime::endpoint::v1::resource_allocation::Backend::Kubernetes(
                        _
                    )
                )
            )
        );
        if !exact {
            return Err(EndpointApplicationError::known_failed_precondition(
                "backend_mismatch",
                "assignment launch and allocation do not match the selected backend",
            ));
        }
        Ok((attempt, backend))
    }

    fn ensure_credit(
        &self,
        active: &HashMap<String, ActiveExecution>,
        assignment: &AttemptAssignment,
        backend: ExecutionBackend,
    ) -> ApplicationResult<()> {
        let total = u32::try_from(active.values().count()).unwrap_or(u32::MAX);
        if total >= self.config.max_inflight_attempts {
            return Err(EndpointApplicationError::known(
                FailureKind::ResourceExhausted,
                "endpoint_capacity_exhausted",
                "assignment exceeded endpoint credit",
                true,
            ));
        }
        let backend_id = &assignment
            .attempt
            .as_ref()
            .expect("validated assignment")
            .compute_endpoint_backend_id;
        let lane_limit = self.config.backends[backend_id].lane_limit;
        let lane_count = active
            .values()
            .filter(|execution| {
                execution.backend == backend
                    && execution
                        .assignment
                        .attempt
                        .as_ref()
                        .is_some_and(|attempt| attempt.compute_endpoint_backend_id == *backend_id)
            })
            .count();
        if u32::try_from(lane_count).unwrap_or(u32::MAX) >= lane_limit {
            return Err(EndpointApplicationError::known(
                FailureKind::ResourceExhausted,
                "backend_capacity_exhausted",
                "assignment exceeded backend lane credit",
                true,
            ));
        }
        Ok(())
    }

    async fn launch_assignment(&self, assignment: AttemptAssignment) -> ApplicationResult<()> {
        let backend = execution_backend(assignment.backend)?;
        match backend {
            ExecutionBackend::Process => self.launch_process(assignment).await,
            ExecutionBackend::Docker => {
                let config = self.container_config();
                let cancellation = self.cancellation_for(&assignment).await?;
                let resource =
                    launch_docker(&config, &self.supervisor, &assignment, cancellation.clone())
                        .await?;
                self.resource_created(&assignment, resource, cancellation)
                    .await
            }
            ExecutionBackend::Kubernetes => {
                Err(EndpointApplicationError::known_failed_precondition(
                    "kubernetes_intent_required",
                    "Kubernetes launch requires a durable dispatch plan",
                ))
            }
        }
    }

    async fn resource_created(
        &self,
        assignment: &AttemptAssignment,
        resource: ManagedResource,
        cancellation: CancellationToken,
    ) -> ApplicationResult<()> {
        let attempt = assignment.attempt.as_ref().expect("validated assignment");
        if let Err(error) = self
            .set_active_resource(&attempt.dispatch_id, resource.clone())
            .await
        {
            if let Err(cleanup) = self.cleanup_owned_resource(&resource).await {
                warn!(
                    resource_id = %resource.resource_id,
                    %cleanup,
                    "container cleanup failed after its assignment became stale"
                );
            }
            return Err(error);
        }
        if let Err(error) = self.emit_resource_created(assignment, &resource).await {
            if let Err(cleanup) = self.cleanup_owned_resource(&resource).await {
                warn!(
                    resource_id = %resource.resource_id,
                    %cleanup,
                    "container cleanup failed after resource report persistence failed"
                );
            }
            return Err(error);
        }
        let application = self.clone();
        let dispatch_id = attempt.dispatch_id.clone();
        let docker_host = self.config.docker_host.clone();
        let unschedulable_timeout = assignment
            .unschedulable_timeout_seconds
            .map(|seconds| Duration::from_secs(u64::from(seconds)));
        let diagnostic_secrets = worker_environment::diagnostic_secrets(assignment);
        tokio::spawn(async move {
            let outcome = tokio::select! {
                biased;
                _ = cancellation.cancelled() => None,
                outcome = containers::monitor_container(
                    &resource,
                    docker_host.as_deref(),
                    unschedulable_timeout,
                    &diagnostic_secrets,
                ) => Some(outcome),
            };
            if let Some(error) = outcome {
                if let Err(terminal) = application
                    .finish_dispatch(
                        &dispatch_id,
                        attempt_event::Event::Failed(attempt_application_failure(error)),
                    )
                    .await
                {
                    warn!(
                        resource_id = %resource.resource_id,
                        %terminal,
                        "container failure could not be durably finalized"
                    );
                    return;
                }
            }
            application.schedule_teardown(dispatch_id, Duration::ZERO);
        });
        Ok(())
    }

    async fn emit_resource_created(
        &self,
        assignment: &AttemptAssignment,
        resource: &ManagedResource,
    ) -> ApplicationResult<()> {
        use athena_proto::runtime::endpoint::v1::{
            attempt_resource_created::Resource, DockerResourceIdentity, KubernetesResourceIdentity,
            ProcessResourceIdentity,
        };
        let identity = match &resource.identity {
            ManagedResourceIdentity::Process {
                pid,
                process_start_id,
                process_group_id,
            } => Resource::Process(ProcessResourceIdentity {
                pid: *pid,
                process_start_id: process_start_id.clone(),
                process_group_id: *process_group_id,
            }),
            ManagedResourceIdentity::Docker {
                docker_host,
                container_id,
                ..
            } => Resource::Docker(DockerResourceIdentity {
                docker_host: docker_host.clone(),
                container_id: container_id.clone(),
            }),
            ManagedResourceIdentity::Kubernetes {
                target,
                namespace,
                name,
                uid,
            } => Resource::Kubernetes(KubernetesResourceIdentity {
                cluster: target.server.clone(),
                namespace: namespace.clone(),
                name: name.clone(),
                uid: uid.clone(),
            }),
        };
        self.send_attempt_event(AttemptEventDraft {
            event_id: Uuid::new_v4().to_string(),
            attempt: assignment
                .attempt
                .clone()
                .expect("validated assignment has attempt"),
            event: attempt_event::Event::ResourceCreated(AttemptResourceCreated {
                resource: Some(identity),
            }),
        })
        .await
    }

    async fn finish_dispatch(
        &self,
        dispatch_id: &str,
        event: attempt_event::Event,
    ) -> ApplicationResult<bool> {
        let execution = {
            let mut active = self.active.lock().await;
            let Some(execution) = active.get_mut(dispatch_id) else {
                return Ok(false);
            };
            if execution.finishing {
                return Ok(false);
            }
            execution.finishing = true;
            execution.clone()
        };
        let attempt = execution
            .assignment
            .attempt
            .expect("validated assignment has attempt");
        if let Err(error) = self
            .send_attempt_event(AttemptEventDraft {
                event_id: Uuid::new_v4().to_string(),
                attempt,
                event,
            })
            .await
        {
            if let Some(execution) = self.active.lock().await.get_mut(dispatch_id) {
                execution.finishing = false;
            }
            return Err(error);
        }
        {
            let mut active = self.active.lock().await;
            let Some(current) = active.get_mut(dispatch_id) else {
                return Err(EndpointApplicationError::known_unavailable(
                    "terminal_teardown_race",
                    "terminal dispatch disappeared before durable teardown",
                ));
            };
            current.terminal_durable = true;
        }
        execution.cancellation.cancel();
        if execution.backend != ExecutionBackend::Kubernetes {
            self.schedule_teardown(dispatch_id.to_owned(), Duration::ZERO);
        }
        Ok(true)
    }

    fn schedule_teardown(&self, dispatch_id: String, delay: Duration) {
        let application = self.clone();
        tokio::spawn(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            for attempt in 1..=TEARDOWN_ATTEMPTS {
                match application.teardown_dispatch(&dispatch_id).await {
                    Ok(_) => return,
                    Err(error) if attempt < TEARDOWN_ATTEMPTS => {
                        warn!(
                            %dispatch_id,
                            %error,
                            attempt,
                            "attempt teardown failed; retrying"
                        );
                        tokio::time::sleep(TEARDOWN_RETRY_DELAY).await;
                    }
                    Err(error) => {
                        warn!(
                            %dispatch_id,
                            %error,
                            "attempt teardown remains durable for recovery"
                        );
                        return;
                    }
                }
            }
        });
    }

    async fn teardown_dispatch(&self, dispatch_id: &str) -> ApplicationResult<bool> {
        let teardown_lock = {
            let active = self.active.lock().await;
            active
                .get(dispatch_id)
                .map(|execution| execution.teardown_lock.clone())
        };
        let Some(teardown_lock) = teardown_lock else {
            return Ok(false);
        };
        let _teardown = teardown_lock.lock().await;
        let execution = {
            let active = self.active.lock().await;
            let Some(execution) = active.get(dispatch_id) else {
                return Ok(false);
            };
            if execution.finishing && !execution.terminal_durable {
                // The physical monitor may observe exit concurrently with durable
                // terminal persistence. The successful terminal writer schedules
                // teardown after flipping this gate; a failed writer leaves the
                // resource and active owner available for retry/recovery.
                return Ok(false);
            }
            execution.cancellation.cancel();
            execution.clone()
        };
        if let Some(resource) = &execution.resource {
            self.cleanup_owned_resource(resource).await?;
        }
        if let Some(worktree) = &execution.execution_worktree {
            let commands = self.commands.as_ref().ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "workspace_runtime_unavailable",
                    "process execution worktree has no workspace endpoint",
                )
            })?;
            commands
                .remove_execution_worktree(worktree, &CancellationToken::new())
                .await?;
        }
        let mut active = self.active.lock().await;
        if active
            .get(dispatch_id)
            .is_some_and(|current| Arc::ptr_eq(&current.teardown_lock, &teardown_lock))
        {
            active.remove(dispatch_id);
            self.rebuild_execution_snapshot(&active);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    async fn send_attempt_event(&self, draft: AttemptEventDraft) -> ApplicationResult<()> {
        if let Err(error) = persist_attempt_event_draft(&self.journal, &draft).await {
            let failure = EndpointApplicationError::known_internal(
                "terminal_persistence_failed",
                format!(
                    "terminal event {} for dispatch {} could not be persisted: {error}",
                    draft.event_id, draft.attempt.dispatch_id,
                ),
            );
            // The first undurable failure is sticky. Publishing it cannot wait
            // for the runtime: cancellation may be executing on that same task.
            self.terminal_tx.send_if_modified(|status| {
                if status.is_err() {
                    return false;
                }
                *status = Err(failure.clone());
                true
            });
            return Err(failure);
        }
        // Only wake the outbox reader. Outcomes live solely in the journal;
        // coalescing successful wakes must never overwrite a persistence error.
        self.terminal_tx.send_if_modified(|status| status.is_ok());
        Ok(())
    }

    async fn cancellation_for(
        &self,
        assignment: &AttemptAssignment,
    ) -> ApplicationResult<CancellationToken> {
        let dispatch_id = &assignment
            .attempt
            .as_ref()
            .expect("validated assignment")
            .dispatch_id;
        self.active
            .lock()
            .await
            .get(dispatch_id)
            .map(|execution| execution.cancellation.clone())
            .ok_or_else(|| {
                EndpointApplicationError::known_failed_precondition(
                    "stale_assignment",
                    "attempt was cancelled before launch",
                )
            })
    }

    async fn set_active_resource(
        &self,
        dispatch_id: &str,
        resource: ManagedResource,
    ) -> ApplicationResult<()> {
        let mut active = self.active.lock().await;
        let execution = active.get_mut(dispatch_id).ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "stale_assignment",
                "attempt was cancelled before its resource was registered",
            )
        })?;
        if execution.finishing || execution.cancellation.is_cancelled() {
            return Err(EndpointApplicationError::known_failed_precondition(
                "stale_assignment",
                "attempt was cancelled before its resource was registered",
            ));
        }
        execution.resource = Some(resource);
        self.rebuild_execution_snapshot(&active);
        Ok(())
    }

    async fn set_execution_worktree(
        &self,
        dispatch_id: &str,
        worktree: ExecutionWorktree,
    ) -> ApplicationResult<()> {
        let mut active = self.active.lock().await;
        let execution = active.get_mut(dispatch_id).ok_or_else(|| {
            EndpointApplicationError::known_failed_precondition(
                "stale_assignment",
                "attempt was cancelled before its execution worktree was registered",
            )
        })?;
        if execution.finishing || execution.cancellation.is_cancelled() {
            return Err(EndpointApplicationError::known_failed_precondition(
                "stale_assignment",
                "attempt was cancelled before its execution worktree was registered",
            ));
        }
        execution.execution_worktree = Some(worktree);
        Ok(())
    }

    async fn cancel_one(&self, dispatch_id: &str, reason: &str) -> ApplicationResult<bool> {
        self.finish_dispatch(
            dispatch_id,
            attempt_event::Event::Killed(AttemptKilled {
                reason: reason.to_owned(),
                event_delivery_diagnostic: None,
            }),
        )
        .await
    }

    fn rebuild_execution_snapshot(&self, active: &HashMap<String, ActiveExecution>) {
        let mut snapshot = self
            .execution_snapshot
            .write()
            .expect("execution snapshot lock poisoned");
        let previous_slots = self.available_slots(&snapshot);
        snapshot.attempts.clear();
        snapshot.backend_counts.clear();
        for execution in active.values() {
            let attempt = execution
                .assignment
                .attempt
                .as_ref()
                .expect("validated assignment");
            snapshot.attempts.insert(
                attempt.dispatch_id.clone(),
                ActiveAttempt {
                    execution_attempt_id: attempt.execution_attempt_id.clone(),
                    dispatch_id: attempt.dispatch_id.clone(),
                    compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.clone(),
                },
            );
            *snapshot
                .backend_counts
                .entry(attempt.compute_endpoint_backend_id.clone())
                .or_default() += 1;
        }
        if self.available_slots(&snapshot) > previous_slots {
            self.capacity_released.notify_one();
        }
    }

    fn available_slots(&self, snapshot: &ExecutionSnapshot) -> u32 {
        if self.draining.load(Ordering::Acquire) {
            return 0;
        }
        let total_active = u32::try_from(snapshot.attempts.len()).unwrap_or(u32::MAX);
        let endpoint_free = self
            .config
            .max_inflight_attempts
            .saturating_sub(total_active);
        let lane_free = self
            .config
            .backends
            .iter()
            .map(|(id, backend)| {
                backend
                    .lane_limit
                    .saturating_sub(*snapshot.backend_counts.get(id).unwrap_or(&0))
            })
            .fold(0_u32, u32::saturating_add);
        endpoint_free.min(lane_free)
    }

    fn container_config(&self) -> ContainerExecutionConfig {
        ContainerExecutionConfig {
            worker_endpoint: self.config.server_endpoint.clone(),
            endpoint_version: self.config.endpoint_version.clone(),
            connection_generation: self.config.connection_generation,
            compute_endpoint_id: self.config.compute_endpoint_id.clone(),
            docker_host: self.config.docker_host.clone(),
            kubernetes_namespace: self.config.kubernetes_namespace.clone(),
        }
    }

    async fn cleanup_owned_resource(&self, resource: &ManagedResource) -> ApplicationResult<()> {
        self.supervisor
            .cleanup_resource(resource)
            .await
            .map_err(|error| {
                EndpointApplicationError::known_unavailable(
                    "attempt_cleanup_failed",
                    error.to_string(),
                )
            })
    }
}

type ApplicationResult<T> = Result<T, EndpointApplicationError>;

impl EndpointRuntimeApplication for RustEndpointApplication {
    fn reconcile_kubernetes(
        &self,
        plans: Vec<athena_proto::runtime::endpoint::v1::KubernetesDispatchPlan>,
    ) -> Pin<Box<dyn Future<Output = ApplicationResult<()>> + Send + '_>> {
        Box::pin(self.reconcile_kubernetes_plans(plans))
    }
    fn refresh_snapshot(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move { self.refresh_workspace_snapshot().await })
    }

    fn capacity_released(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(self.capacity_released.notified())
    }

    fn snapshot(&self) -> EndpointRuntimeSnapshot {
        let mut snapshot = self
            .workspace_snapshot
            .read()
            .expect("workspace snapshot lock poisoned")
            .clone();
        let execution = self
            .execution_snapshot
            .read()
            .expect("execution snapshot lock poisoned");
        snapshot.active_attempts = execution.attempts.values().cloned().collect();
        snapshot.available_slots = self.available_slots(&execution);
        snapshot.callback_queue_depth = snapshot
            .callback_queue_depth
            .saturating_add(execution.callback_queue_depth);
        snapshot
    }

    fn handle_command(
        &self,
        command: EndpointCommand,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<command_result::Outcome, EndpointApplicationError>>
                + Send
                + '_,
        >,
    > {
        Box::pin(async move {
            let payload = command.payload.clone().ok_or_else(|| {
                EndpointApplicationError::known_invalid_argument(
                    "invalid_command",
                    "endpoint command omitted its payload",
                )
            })?;
            match payload {
                endpoint_command::Payload::Drain(drain) => {
                    self.begin_drain(Duration::from_secs(u64::from(drain.grace_seconds)))
                        .await?;
                    Ok(command_result::Outcome::Completed(EmptyCommandResult {}))
                }
                _ => {
                    let commands = self.commands.as_ref().ok_or_else(|| {
                        EndpointApplicationError::known_invalid_argument(
                            "workspace_command_unsupported",
                            "runner endpoints do not own workspace commands",
                        )
                    })?;
                    let outcome = commands.handle_command(command).await?;
                    self.refresh_workspace_snapshot().await?;
                    Ok(outcome)
                }
            }
        })
    }

    fn command_result_acknowledged(
        &self,
        command_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move {
            if let Some(commands) = &self.commands {
                commands.command_result_acknowledged(&command_id).await?;
            }
            Ok(())
        })
    }

    fn accept_assignment(
        &self,
        assignment: AttemptAssignment,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move { self.accept(assignment).await })
    }

    fn cancel_dispatch(
        &self,
        dispatch_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move {
            self.cancel_one(&dispatch_id, "server_cancelled").await?;
            Ok(())
        })
    }

    fn continue_live(
        &self,
        attempt: ActiveAttempt,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(recovery::continue_live(self, attempt))
    }

    fn discard_live(
        &self,
        dispatch_id: String,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(recovery::discard_live(self, dispatch_id))
    }

    fn cleanup_recovered(
        &self,
        resource: ManagedResource,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move { self.cleanup_owned_resource(&resource).await })
    }

    fn cleanup_pending_launch(
        &self,
        pending: PendingLaunch,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move {
            self.supervisor
                .cleanup_pending_launch(&pending)
                .await
                .map_err(|error| {
                    EndpointApplicationError::known_unavailable(
                        "pending_launch_cleanup_failed",
                        error.to_string(),
                    )
                })?;
            Ok(())
        })
    }

    fn cleanup_fresh_process_execution_state(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move {
            self.supervisor
                .sweep_docker_attempt_workspaces()
                .await
                .map_err(|error| {
                    EndpointApplicationError::known_unavailable(
                        "attempt_cleanup_failed",
                        error.to_string(),
                    )
                })?;
            if let Some(commands) = &self.commands {
                commands
                    .sweep_execution_worktrees(&self.config.state_dir.join("execution"))
                    .await?;
            }
            Ok(())
        })
    }

    fn begin_drain(
        &self,
        grace: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<(), EndpointApplicationError>> + Send + '_>> {
        Box::pin(async move {
            self.draining.store(true, Ordering::Release);
            self.detach_kubernetes().await;
            let deadline = tokio::time::Instant::now() + grace;
            let process_cleanup_budget =
                PROCESS_TERMINATION_GRACE.saturating_add(PROCESS_CLEANUP_MARGIN);
            let cleanup_reserve = (grace / 4).max(process_cleanup_budget).min(grace);
            let cooperative_deadline = deadline
                .checked_sub(cleanup_reserve)
                .unwrap_or_else(tokio::time::Instant::now);
            if let Some(commands) = &self.commands {
                let remaining =
                    cooperative_deadline.saturating_duration_since(tokio::time::Instant::now());
                tokio::time::timeout(remaining, commands.begin_drain(remaining))
                    .await
                    .map_err(|_| {
                        EndpointApplicationError::known_unavailable(
                            "workspace_drain_deadline",
                            "workspace lanes exceeded their drain deadline",
                        )
                    })??;
            }
            while !self.active.lock().await.is_empty()
                && tokio::time::Instant::now() < cooperative_deadline
            {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            let dispatches = {
                let active = self.active.lock().await;
                active.keys().cloned().collect::<Vec<_>>()
            };
            let cleanup = futures_util::stream::iter(dispatches)
                .map(|dispatch_id| async move {
                    self.finish_dispatch(
                        &dispatch_id,
                        attempt_event::Event::Failed(attempt_application_failure(
                            EndpointApplicationError::known_unavailable(
                                "endpoint_draining",
                                "the endpoint stopped before its worker completed",
                            ),
                        )),
                    )
                    .await
                })
                .buffer_unordered(16)
                .collect::<Vec<_>>();
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let results = tokio::time::timeout(remaining, cleanup)
                .await
                .map_err(|_| {
                    EndpointApplicationError::known_unavailable(
                        "execution_drain_deadline",
                        "attempt cleanup exceeded the endpoint drain deadline",
                    )
                })?;
            for result in results {
                result?;
            }
            while !self.active.lock().await.is_empty() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            if !self.active.lock().await.is_empty() {
                return Err(EndpointApplicationError::known_unavailable(
                    "execution_drain_deadline",
                    "attempt teardown exceeded the endpoint drain deadline",
                ));
            }
            Ok(())
        })
    }
}

pub(super) fn attempt_identity(
    config: &EndpointExecutionConfig,
    assignment: &AttemptAssignment,
) -> AttemptIdentity {
    let attempt = assignment.attempt.as_ref().expect("validated assignment");
    AttemptIdentity {
        run_id: assignment.run_id.clone(),
        node_id: assignment.node_id.clone(),
        attempt_id: attempt.execution_attempt_id.clone(),
        dispatch_id: attempt.dispatch_id.clone(),
        compute_endpoint_backend_id: attempt.compute_endpoint_backend_id.clone(),
        execution_generation: config.connection_generation,
    }
}

#[cfg(test)]
mod tests;
