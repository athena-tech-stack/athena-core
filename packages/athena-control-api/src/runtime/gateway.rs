//! The tonic gRPC worker gateway: the Rust side of the typed boundary to the
//! stateless Python provider runtime worker. See the `runtime` module doc for
//! the registry/fencing model.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

use athena_core_control::session_tool_catalog_hash;
use athena_proto::runtime::worker::v1::{
    assign_task,
    runtime_worker_gateway_service_server::{
        RuntimeWorkerGatewayService as RuntimeWorkerGatewayServiceRpc,
        RuntimeWorkerGatewayServiceServer,
    },
    task_completed, task_event, worker_session_request, worker_session_response, AssignTask,
    CancelTask, CompactionResult, CompactionSpec, Drain, DrainState, ErrorInfo, HelloAck,
    InferenceAdapter, InferenceAuthScheme, InferenceTarget, ModelTurnResult, ModelTurnSpec,
    RuntimeWorkerProtocolRevision, WorkerSessionRequest, WorkerSessionResponse,
};
use athena_proto::transport::RUNTIME_WORKER_MAX_MESSAGE_BYTES;
use athena_runtime_plane::{
    session_assistant_text_delta_stream_payload_for_stream_key, SessionStreamPayload,
};
use futures_util::future::join_all;
use regex::Regex;
use tokio::sync::{mpsc, oneshot, Mutex, RwLock};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::metadata::MetadataMap;
use tonic::transport::Server;
use tonic::{Request, Response, Status, Streaming};
use uuid::Uuid;

use super::convert::{inference_target_adapter, validated_worker_adapters};
use crate::session_fanout::SessionStreamFanout;

pub const MODULE_OWNER: &str =
    "runtime worker gateway: typed gRPC boundary to the stateless Python provider worker";
pub const RUNTIME_WORKER_GRPC_SERVICE: &str =
    "athena.runtime.worker.v1.RuntimeWorkerGatewayService";

/// What the Python worker legitimately owns behind this boundary.
pub const PYTHON_WORKER_OWNS: &[&str] = &["LLM provider SDK calls", "compaction helpers"];
/// Durable semantic ownership that never crosses to the worker.
pub const PYTHON_WORKER_MUST_NOT_OWN: &[&str] = &[
    "run lifecycle truth",
    "session lifecycle truth",
    "transcript status truth",
    "turn phase truth",
    "gate state",
    "permission state",
    "daemon routing",
    "event sequencing",
    "workflow execution lifecycle",
];

/// Metadata header carrying the worker shared-secret token.
pub const WORKER_TOKEN_HEADER: &str = "x-athena-worker-token";
/// Default liveness window: a worker with no heartbeat inside this window is
/// expired and its in-flight tasks resolve as lost.
pub const DEFAULT_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(30);
/// Time a control-plane shutdown gives workers to finish owned work before
/// their streams are fenced. This fits inside the server's listener deadline.
pub const DEFAULT_WORKER_DRAIN_GRACE: Duration = Duration::from_secs(20);

const CONTROL_CHANNEL_BUFFER: usize = 64;
const EVENT_CHANNEL_BUFFER: usize = 256;
const STALENESS_SWEEP_INTERVAL: Duration = Duration::from_secs(5);
const WORKER_FAILURE_MESSAGE_MAX_CHARS: usize = 2_048;
const WORKER_FAILURE_METADATA_MAX_CHARS: usize = 256;

static BEARER_SECRET: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
    Regex::new(r"(?i)\bbearer\s+[a-z0-9._~+/=-]+").expect("valid bearer-secret regex")
});
static NAMED_SECRET: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
    Regex::new(
        r#"(?i)(\b(?:authorization|api[_ -]?key|access[_ -]?token|token|secret|password|ephemeral[_ -]?credential|credential)\b[\"']?\s*[:=]\s*[\"']?)([^\"'\s,;}]+)"#,
    )
    .expect("valid named-secret regex")
});
static PROVIDER_KEY_SECRET: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
    Regex::new(r"(?i)\b(?:sk|rk|pk)-[a-z0-9_-]{8,}").expect("valid provider-key regex")
});

fn sanitize_worker_text(value: String, max_chars: usize) -> String {
    let value = BEARER_SECRET.replace_all(&value, "Bearer [REDACTED]");
    let value = NAMED_SECRET.replace_all(&value, "$1[REDACTED]");
    let value = PROVIDER_KEY_SECRET.replace_all(&value, "[REDACTED]");
    value
        .chars()
        .filter(|character| !character.is_control() || matches!(character, '\n' | '\t'))
        .take(max_chars)
        .collect::<String>()
        .trim()
        .to_owned()
}

/// Worker errors are untrusted wire input. Preserve the typed routing fields,
/// but redact credentials and cap every worker-controlled string before it can
/// reach logs, durable state, or a later model request.
pub(super) fn sanitize_worker_error_info(error: ErrorInfo) -> ErrorInfo {
    let Some(protocol_failure) = error.failure else {
        return internal_worker_error("TaskFailed carried no Failure");
    };
    // Reject malformed wire failures before normalization can conceal them.
    if crate::application_error::decode_protocol_failure(protocol_failure.clone()).is_err() {
        return internal_worker_error("TaskFailed carried an invalid Failure");
    }
    let failure = {
        let mut failure = protocol_failure;
        failure.code = sanitize_worker_text(failure.code, WORKER_FAILURE_METADATA_MAX_CHARS);
        failure.message = sanitize_worker_text(failure.message, WORKER_FAILURE_MESSAGE_MAX_CHARS);
        failure
    };
    if crate::application_error::decode_protocol_failure(failure.clone()).is_err() {
        return internal_worker_error("TaskFailed carried an invalid Failure");
    }
    ErrorInfo {
        failure: Some(failure),
        provider_status: error.provider_status,
        provider: sanitize_worker_text(error.provider, WORKER_FAILURE_METADATA_MAX_CHARS),
        provider_request_id: sanitize_worker_text(
            error.provider_request_id,
            WORKER_FAILURE_METADATA_MAX_CHARS,
        ),
        provider_error_type: sanitize_worker_text(
            error.provider_error_type,
            WORKER_FAILURE_METADATA_MAX_CHARS,
        ),
        provider_error_code: sanitize_worker_text(
            error.provider_error_code,
            WORKER_FAILURE_METADATA_MAX_CHARS,
        ),
    }
}

fn internal_worker_error(message: impl Into<String>) -> ErrorInfo {
    ErrorInfo {
        failure: Some(crate::application_error::encode_protocol_failure(
            athena_core_control::Failure::known(
                athena_core_control::FailureKind::Internal,
                "worker_internal",
                message,
            ),
        )),
        ..Default::default()
    }
}

fn validate_worker_tool_catalog_hash(actual: &str) -> Result<(), Status> {
    if actual == session_tool_catalog_hash() {
        Ok(())
    } else {
        Err(Status::failed_precondition(
            "worker tool catalog does not match this control-plane release",
        ))
    }
}

fn validate_worker_protocol_revision(actual: i32) -> Result<(), Status> {
    if RuntimeWorkerProtocolRevision::try_from(actual)
        == Ok(RuntimeWorkerProtocolRevision::OrderedContext)
    {
        Ok(())
    } else {
        Err(Status::failed_precondition(
            "worker runtime-worker protocol revision does not match this control-plane release",
        ))
    }
}

/// A non-terminal observation streamed from the worker for an in-flight task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskStreamEvent {
    pub seq: u64,
    pub stream_key: String,
    pub delta: String,
}

/// The terminal disposition of an assigned task.
#[derive(Debug)]
pub enum TaskOutcome {
    ModelTurn(ModelTurnResult),
    Compaction(CompactionResult),
    Failed(ErrorInfo),
    Cancelled,
    /// The worker was fenced, disconnected, or expired before it reported a
    /// terminal result. The control plane must treat this as retryable-elsewhere.
    Lost,
}

/// Handle to one assigned task: its live event stream plus a future that
/// resolves once the task terminates.
#[derive(Debug)]
pub struct AssignedTask {
    task_id: String,
    worker_session_id: String,
    /// Live per-task observations (text deltas, provider retries). Closes when
    /// the task terminates.
    pub events: mpsc::Receiver<TaskStreamEvent>,
    completion: oneshot::Receiver<TaskOutcome>,
}

impl AssignedTask {
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    pub fn worker_session_id(&self) -> &str {
        &self.worker_session_id
    }

    /// Await the terminal outcome. A dropped completion channel (which the
    /// gateway never intends) is surfaced as `Lost`, never a panic.
    pub async fn outcome(self) -> TaskOutcome {
        self.completion.await.unwrap_or(TaskOutcome::Lost)
    }
}

/// Failure modes when handing a task to a worker.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum AssignmentError {
    #[error("no worker registered for session {0}")]
    UnknownWorker(String),
    #[error("worker {0} is draining and cannot accept new tasks")]
    Draining(String),
    #[error("task {0} is already in flight on this worker")]
    DuplicateTask(String),
    #[error("worker {0} stream is closed")]
    WorkerUnavailable(String),
    #[error("no compatible worker is connected for inference adapter {0}")]
    NoCompatibleWorkerConnected(String),
    #[error("invalid inference target: {0}")]
    InvalidInferenceTarget(String),
}

/// Result of one process-wide gateway drain. A worker is graceful only when
/// its stream closes inside the advertised window; all remaining sessions are
/// fenced at the deadline so server shutdown cannot hang.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerDrainReport {
    pub requested: usize,
    pub graceful: usize,
    pub forced: usize,
}

/// Where a task's streamed text deltas publish, when the task is a session
/// model turn. Present only for assignments that carry session identity; when
/// set, the gateway shapes and publishes deltas into the shared runtime-plane
/// session-stream buffer in-process using the canonical stream payload,
/// instead of forwarding them to the `AssignedTask` event channel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionDeltaTarget {
    pub transcript_id: Uuid,
    pub directive_id: Uuid,
    pub stream_occurrence_id: Uuid,
}

struct PendingTask {
    events: mpsc::Sender<TaskStreamEvent>,
    completion: oneshot::Sender<TaskOutcome>,
    delta_target: Option<SessionDeltaTarget>,
}

struct WorkerTasks {
    pending: HashMap<String, PendingTask>,
    fence_tx: Option<oneshot::Sender<()>>,
}

struct WorkerHandle {
    worker_id: String,
    worker_session_id: String,
    control_tx: mpsc::Sender<Result<WorkerSessionResponse, Status>>,
    adapters: Vec<InferenceAdapter>,
    /// Monotonic per-connection admission fence. Cancellation wakes every
    /// assignment waiting for control-channel capacity; it is never reset.
    admission_closed: CancellationToken,
    /// Serializes new handoffs with graceful drain. Task results and forced
    /// disconnects stay independent of a handoff's database commit.
    handoff: Arc<Mutex<()>>,
    tasks: std::sync::Mutex<WorkerTasks>,
    last_heartbeat: Mutex<Instant>,
}

impl WorkerHandle {
    fn new(
        worker_id: String,
        worker_session_id: String,
        control_tx: mpsc::Sender<Result<WorkerSessionResponse, Status>>,
        adapters: Vec<InferenceAdapter>,
        fence_tx: oneshot::Sender<()>,
    ) -> Self {
        Self {
            worker_id,
            worker_session_id,
            control_tx,
            adapters,
            admission_closed: CancellationToken::new(),
            handoff: Default::default(),
            tasks: std::sync::Mutex::new(WorkerTasks {
                pending: HashMap::new(),
                fence_tx: Some(fence_tx),
            }),
            last_heartbeat: Mutex::new(Instant::now()),
        }
    }

    fn tasks(&self) -> std::sync::MutexGuard<'_, WorkerTasks> {
        self.tasks.lock().expect("worker task registry poisoned")
    }

    fn signal_admission_closed(&self) {
        self.admission_closed.cancel();
    }

    async fn close_admission(&self) {
        // Signal first so reserve and commit-gate waiters are cancelled before
        // shutdown waits behind an assignment already committing.
        self.signal_admission_closed();
        let commit = self.handoff.lock().await;
        drop(commit);
    }
}

struct GatewayInner {
    workers: RwLock<HashMap<String, Arc<WorkerHandle>>>,
    accepting_workers: AtomicBool,
    heartbeat_timeout: Duration,
    shutdown_grace: Duration,
    worker_token: Option<String>,
    echo_selftest: bool,
    /// Durable cross-replica publisher. Production supplies this whenever the
    /// control plane has PostgreSQL.
    session_fanout: Option<SessionStreamFanout>,
}

pub(crate) struct WorkerSlot<'a> {
    gateway: &'a GatewayInner,
    handle: Arc<WorkerHandle>,
    permit: mpsc::OwnedPermit<Result<WorkerSessionResponse, Status>>,
}

impl WorkerSlot<'_> {
    /// Non-blocking preflight before committing a durable sample receipt so
    /// already-draining workers or duplicate task IDs fail before touching PostgreSQL.
    pub(crate) fn check_ready(&self, task_id: &str) -> Result<(), AssignmentError> {
        let handle = &self.handle;
        let closed = || AssignmentError::Draining(handle.worker_session_id.clone());
        if handle.admission_closed.is_cancelled()
            || !self.gateway.accepting_workers.load(Ordering::SeqCst)
        {
            return Err(closed());
        }
        let tasks = handle.tasks();
        if tasks.fence_tx.is_none() {
            return Err(closed());
        }
        if tasks.pending.contains_key(task_id) {
            return Err(AssignmentError::DuplicateTask(task_id.to_owned()));
        }
        Ok(())
    }

    pub(crate) async fn ready(self, task_id: String) -> Result<ReadyAssignment, AssignmentError> {
        let handle = &self.handle;
        let closed = || AssignmentError::Draining(handle.worker_session_id.clone());
        let handoff = tokio::select! {
            biased;
            _ = handle.admission_closed.cancelled() => return Err(closed()),
            handoff = handle.handoff.clone().lock_owned() => handoff,
        };
        if handle.admission_closed.is_cancelled()
            || !self.gateway.accepting_workers.load(Ordering::SeqCst)
        {
            return Err(closed());
        }
        let tasks = handle.tasks();
        if tasks.fence_tx.is_none() {
            return Err(closed());
        }
        if tasks.pending.contains_key(&task_id) {
            return Err(AssignmentError::DuplicateTask(task_id));
        }
        drop(tasks);
        Ok(ReadyAssignment {
            task_id,
            handle: self.handle,
            _handoff: handoff,
            permit: self.permit,
        })
    }
}

/// Holds the drain fence from final assignment admission through frame enqueue.
pub(crate) struct ReadyAssignment {
    task_id: String,
    handle: Arc<WorkerHandle>,
    _handoff: tokio::sync::OwnedMutexGuard<()>,
    permit: mpsc::OwnedPermit<Result<WorkerSessionResponse, Status>>,
}

impl ReadyAssignment {
    pub(crate) fn send(
        self,
        spec: assign_task::Spec,
        delta_target: Option<SessionDeltaTarget>,
    ) -> AssignedTask {
        let (events, event_rx) = mpsc::channel(EVENT_CHANNEL_BUFFER);
        let (completion, completion_rx) = oneshot::channel();
        let mut tasks = self.handle.tasks();
        if tasks.fence_tx.is_some() {
            tasks.pending.insert(
                self.task_id.clone(),
                PendingTask {
                    events,
                    completion,
                    delta_target,
                },
            );
            self.permit.send(Ok(WorkerSessionResponse {
                body: Some(worker_session_response::Body::AssignTask(AssignTask {
                    task_id: self.task_id.clone(),
                    spec: Some(spec),
                })),
            }));
        } else {
            let _ = completion.send(TaskOutcome::Lost);
        }
        AssignedTask {
            task_id: self.task_id,
            worker_session_id: self.handle.worker_session_id.clone(),
            events: event_rx,
            completion: completion_rx,
        }
    }
}

/// Construction options for the gateway.
pub struct GatewayOptions {
    /// Shared secret required in the worker's metadata; `None` trusts loopback.
    pub worker_token: Option<String>,
    /// Liveness window before a silent worker is expired.
    pub heartbeat_timeout: Duration,
    /// Bounded grace used when the gateway listener is shutting down.
    pub shutdown_grace: Duration,
    /// When set, the gateway assigns an `__echo__` model turn to every worker
    /// that connects and prints a marker line with the outcome. This exists
    /// only to drive the isolated end-to-end smoke; it is never enabled in
    /// product runtimes.
    pub echo_selftest: bool,
    pub session_fanout: Option<SessionStreamFanout>,
}

/// Marker line printed to stdout by the echo self-test on success. The isolated
/// smoke greps for it.
pub const ECHO_SELFTEST_OK_MARKER: &str = "WORKER_GATEWAY_SELFTEST_OK";
/// Marker line printed to stdout by the echo self-test on failure.
pub const ECHO_SELFTEST_FAIL_MARKER: &str = "WORKER_GATEWAY_SELFTEST_FAIL";

/// The tonic-served runtime worker gateway. Cheap to clone (shared inner), as
/// tonic requires per-connection.
#[derive(Clone)]
pub struct RuntimeWorkerGateway {
    inner: Arc<GatewayInner>,
}

impl RuntimeWorkerGateway {
    pub fn new(worker_token: Option<String>, heartbeat_timeout: Duration) -> Self {
        Self::with_options(GatewayOptions {
            worker_token,
            heartbeat_timeout,
            shutdown_grace: DEFAULT_WORKER_DRAIN_GRACE,
            echo_selftest: false,
            session_fanout: None,
        })
    }

    pub fn with_options(options: GatewayOptions) -> Self {
        Self {
            inner: Arc::new(GatewayInner {
                workers: RwLock::new(HashMap::new()),
                accepting_workers: AtomicBool::new(true),
                heartbeat_timeout: options.heartbeat_timeout,
                shutdown_grace: options.shutdown_grace,
                worker_token: options.worker_token,
                echo_selftest: options.echo_selftest,
                session_fanout: options.session_fanout,
            }),
        }
    }

    pub(crate) fn session_fanout(&self) -> Option<SessionStreamFanout> {
        self.inner.session_fanout.clone()
    }

    /// Publish a schema-generated post-commit payload into the replayable hub.
    pub(crate) async fn publish_session_payload(
        &self,
        transcript_id: Uuid,
        payload: SessionStreamPayload,
    ) {
        self.inner
            .publish_session_payload(transcript_id, payload)
            .await;
    }

    /// Publish runtime-produced output only while the transcript remains in
    /// its current unfenced lifecycle generation. Archive terminal payloads
    /// intentionally use `publish_session_payload` after commit instead.
    pub(crate) async fn publish_active_session_payload(
        &self,
        transcript_id: Uuid,
        payload: SessionStreamPayload,
    ) {
        self.inner
            .publish_active_session_payload(transcript_id, payload)
            .await;
    }

    /// Fence a cancellation-resistant worker session. Every in-flight task on
    /// that connection resolves as lost and any late frames are rejected by
    /// the worker-session fencing token.
    pub(crate) async fn retire_worker_session(&self, worker_session_id: &str) -> bool {
        self.inner.remove_worker(worker_session_id).await
    }

    /// Assign a model turn to a specific connected worker.
    pub async fn assign_model_turn(
        &self,
        worker_session_id: &str,
        task_id: impl Into<String>,
        spec: ModelTurnSpec,
    ) -> Result<AssignedTask, AssignmentError> {
        self.inner
            .assign(
                worker_session_id,
                task_id.into(),
                assign_task::Spec::ModelTurn(spec),
                None,
            )
            .await
    }

    /// Assign a session model turn to the least-loaded connected worker that
    /// advertises the spec's inference adapter, publishing its text deltas into
    /// the shared runtime-plane session-stream buffer. The durable transcript
    /// scheduler normally waits before this point when no compatible worker is
    /// connected; this method still reports a disconnect race to its caller.
    pub async fn dispatch_model_turn(
        &self,
        task_id: impl Into<String>,
        spec: ModelTurnSpec,
        delta_target: SessionDeltaTarget,
    ) -> Result<AssignedTask, AssignmentError> {
        Ok(self
            .reserve_model_turn(&spec)
            .await?
            .ready(task_id.into())
            .await?
            .send(assign_task::Spec::ModelTurn(spec), Some(delta_target)))
    }

    pub(crate) async fn reserve_model_turn(
        &self,
        spec: &ModelTurnSpec,
    ) -> Result<WorkerSlot<'_>, AssignmentError> {
        let adapter = inference_target_adapter(spec.inference_target.as_ref())
            .map_err(AssignmentError::InvalidInferenceTarget)?;
        self.inner.reserve_available(adapter).await
    }

    /// Assign compaction to the least-loaded worker that supports the spec's
    /// inference adapter. Compaction performs a provider call but never owns
    /// durable transcript state.
    pub async fn dispatch_compaction(
        &self,
        task_id: impl Into<String>,
        spec: CompactionSpec,
    ) -> Result<AssignedTask, AssignmentError> {
        let adapter = inference_target_adapter(spec.inference_target.as_ref())
            .map_err(AssignmentError::InvalidInferenceTarget)?;
        self.inner
            .assign_available(
                adapter,
                task_id.into(),
                assign_task::Spec::Compaction(spec),
                None,
            )
            .await
    }

    /// Ask a worker to cancel an in-flight task. The worker replies with a
    /// terminal `TaskCancelled`, which resolves the assignment.
    pub async fn cancel_task(
        &self,
        worker_session_id: &str,
        task_id: impl Into<String>,
        reason: impl Into<String>,
    ) -> Result<(), AssignmentError> {
        let handle = self
            .inner
            .handle_for(worker_session_id)
            .await
            .ok_or_else(|| AssignmentError::UnknownWorker(worker_session_id.to_string()))?;
        send_control(
            &handle,
            worker_session_response::Body::CancelTask(CancelTask {
                task_id: task_id.into(),
                reason: reason.into(),
            }),
        )
        .await
        .map_err(|_| AssignmentError::WorkerUnavailable(worker_session_id.to_string()))
    }

    /// Stop assignment admission for every connected worker, ask all streams
    /// to drain concurrently, and fence any stream that remains at the shared
    /// deadline. Admission is closed before the first Drain frame is sent.
    pub async fn drain_all_workers(&self, grace: Duration) -> WorkerDrainReport {
        self.inner.accepting_workers.store(false, Ordering::SeqCst);
        // The one shutdown deadline begins before waiting on any per-worker
        // admission commit gate or bounded control channel.
        let deadline = tokio::time::Instant::now() + grace;
        let handles: Vec<Arc<WorkerHandle>> =
            self.inner.workers.read().await.values().cloned().collect();
        let requested = handles.len();
        if requested == 0 {
            return WorkerDrainReport {
                requested: 0,
                graceful: 0,
                forced: 0,
            };
        }

        // Wake every queued assignment synchronously before waiting for any
        // assignment that had already entered its short commit section.
        for handle in &handles {
            handle.signal_admission_closed();
        }
        let grace_seconds = grace.as_secs().clamp(1, u32::MAX as u64) as u32;
        join_all(handles.iter().map(|handle| async move {
            if tokio::time::timeout_at(deadline, handle.close_admission())
                .await
                .is_err()
            {
                return;
            }
            let _ = tokio::time::timeout_at(
                deadline,
                send_control(
                    handle,
                    worker_session_response::Body::Drain(Drain { grace_seconds }),
                ),
            )
            .await;
        }))
        .await;

        let session_ids: Vec<String> = handles
            .iter()
            .map(|handle| handle.worker_session_id.clone())
            .collect();
        loop {
            let live = {
                let workers = self.inner.workers.read().await;
                session_ids
                    .iter()
                    .filter(|session_id| workers.contains_key(*session_id))
                    .count()
            };
            if live == 0 || tokio::time::Instant::now() >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            tokio::time::sleep(remaining.min(Duration::from_millis(10))).await;
        }

        let remaining: Vec<String> = {
            let workers = self.inner.workers.read().await;
            session_ids
                .iter()
                .filter(|session_id| workers.contains_key(*session_id))
                .cloned()
                .collect()
        };
        for session_id in &remaining {
            self.inner.remove_worker(session_id).await;
        }
        WorkerDrainReport {
            requested,
            graceful: requested.saturating_sub(remaining.len()),
            forced: remaining.len(),
        }
    }

    /// Expire workers whose heartbeats have gone stale, resolving their
    /// in-flight tasks as lost. Returns the fenced session ids.
    pub async fn expire_stale_workers(&self) -> Vec<String> {
        self.inner.expire_stale_workers().await
    }

    /// Number of currently connected workers.
    pub async fn connected_worker_count(&self) -> usize {
        self.inner.workers.read().await.len()
    }

    /// Inference adapters advertised by connected, non-draining workers. This
    /// is a health/placement projection, not a task-capacity projection.
    pub async fn connected_worker_adapters(&self) -> Vec<InferenceAdapter> {
        if !self.inner.accepting_workers.load(Ordering::SeqCst) {
            return Vec::new();
        }
        let workers = self.inner.workers.read().await;
        let mut adapters = std::collections::BTreeSet::new();
        for handle in workers.values() {
            if !handle.admission_closed.is_cancelled() {
                adapters.extend(handle.adapters.iter().copied());
            }
        }
        adapters.into_iter().collect()
    }

    /// Whether a healthy, non-draining worker advertises this adapter. Task
    /// saturation is intentionally ignored: the transcript queue waits for
    /// capacity instead of treating temporary fullness as adapter absence.
    pub async fn has_connected_worker_for_adapter(&self, adapter: InferenceAdapter) -> bool {
        if !self.inner.accepting_workers.load(Ordering::SeqCst) {
            return false;
        }
        let workers = self.inner.workers.read().await;
        for handle in workers.values() {
            if handle.adapters.contains(&adapter) && !handle.admission_closed.is_cancelled() {
                return true;
            }
        }
        false
    }

    /// Inference adapters a connected worker advertised at Hello. Later stages
    /// route model turns only to workers that advertise the target adapter.
    pub async fn worker_adapters(&self, worker_session_id: &str) -> Option<Vec<InferenceAdapter>> {
        self.inner
            .handle_for(worker_session_id)
            .await
            .map(|handle| handle.adapters.clone())
    }

    async fn run_staleness_sweeper(self, interval: Duration) {
        let mut ticker = tokio::time::interval(interval);
        loop {
            ticker.tick().await;
            self.inner.expire_stale_workers().await;
        }
    }
}

impl GatewayInner {
    async fn publish_active_session_payload(
        &self,
        transcript_id: Uuid,
        payload: SessionStreamPayload,
    ) {
        if let Some(fanout) = self.session_fanout.as_ref() {
            match fanout.publish_active(transcript_id, payload).await {
                Ok(_) => {}
                Err(error) => tracing::warn!(
                    error = %error,
                    %transcript_id,
                    "durable active-session stream publication failed closed"
                ),
            }
            return;
        }
        tracing::warn!(
            %transcript_id,
            "durable active-session stream fanout is unavailable; presentation event was not published"
        );
    }

    async fn publish_session_payload(&self, transcript_id: Uuid, payload: SessionStreamPayload) {
        if let Some(fanout) = self.session_fanout.as_ref() {
            if let Err(error) = fanout.publish(transcript_id, payload.clone()).await {
                tracing::warn!(
                    error = %error,
                    %transcript_id,
                    "durable session stream fanout failed closed"
                );
            }
            return;
        }
        tracing::warn!(
            %transcript_id,
            "durable session stream fanout is unavailable; presentation event was not published"
        );
    }

    /// Returns a rejection `Status` if the worker token is required and missing
    /// or wrong; `None` when the connection is authorized.
    fn authorize(&self, metadata: &MetadataMap) -> Option<Status> {
        // No token configured: loopback default, no worker auth.
        let expected = self.worker_token.as_deref()?;
        let provided = metadata
            .get(WORKER_TOKEN_HEADER)
            .and_then(|value| value.to_str().ok());
        match provided {
            Some(token) if token == expected => None,
            _ => Some(Status::unauthenticated(
                "missing or invalid x-athena-worker-token",
            )),
        }
    }

    async fn handle_for(&self, session_id: &str) -> Option<Arc<WorkerHandle>> {
        self.workers.read().await.get(session_id).cloned()
    }

    /// Pick the least-loaded connected, non-draining worker, optionally
    /// constrained to workers advertising `adapter`. Transcript admission is
    /// the provider-work bound; the gateway does not invent a second worker
    /// capacity rejection path.
    async fn select_worker(&self, adapter: Option<InferenceAdapter>) -> Option<String> {
        if !self.accepting_workers.load(Ordering::SeqCst) {
            return None;
        }
        let workers = self.workers.read().await;
        let mut best: Option<(usize, String)> = None;
        for (session_id, handle) in workers.iter() {
            if let Some(adapter) = adapter {
                if !handle.adapters.contains(&adapter) {
                    continue;
                }
            }
            if handle.admission_closed.is_cancelled() {
                continue;
            }
            let active = handle.tasks().pending.len();
            let is_better = best
                .as_ref()
                .map(|(best_active, _)| active < *best_active)
                .unwrap_or(true);
            if is_better {
                best = Some((active, session_id.clone()));
            }
        }
        best.map(|(_, session_id)| session_id)
    }

    /// Shape and publish one text delta into the shared runtime-plane session
    /// stream so browser watch messages use the canonical per-delta projection.
    async fn publish_session_delta(
        &self,
        target: SessionDeltaTarget,
        stream_key: &str,
        delta: &str,
    ) {
        let Ok(payload) = session_assistant_text_delta_stream_payload_for_stream_key(
            target.directive_id,
            target.stream_occurrence_id,
            stream_key,
            delta,
        ) else {
            tracing::error!(
                transcript_id = %target.transcript_id,
                directive_id = %target.directive_id,
                "server produced a noncanonical session text delta"
            );
            return;
        };
        self.publish_active_session_payload(target.transcript_id, payload)
            .await;
    }

    /// Register a freshly-hello'd worker, fencing any prior stream for the same
    /// `worker_id`.
    async fn register_worker(&self, handle: Arc<WorkerHandle>) -> Result<(), Status> {
        if !self.accepting_workers.load(Ordering::SeqCst) {
            return Err(Status::unavailable("runtime worker gateway is draining"));
        }
        let displaced = {
            let mut workers = self.workers.write().await;
            if !self.accepting_workers.load(Ordering::SeqCst) {
                return Err(Status::unavailable("runtime worker gateway is draining"));
            }
            let existing_session = workers
                .values()
                .find(|existing| existing.worker_id == handle.worker_id)
                .map(|existing| existing.worker_session_id.clone());
            let displaced = existing_session.and_then(|session| workers.remove(&session));
            workers.insert(handle.worker_session_id.clone(), handle);
            displaced
        };
        if let Some(old) = displaced {
            fence(&old);
        }
        Ok(())
    }

    /// Remove a worker by session id, resolving its in-flight tasks as lost.
    async fn remove_worker(&self, session_id: &str) -> bool {
        let removed = self.workers.write().await.remove(session_id);
        match removed {
            Some(handle) => {
                fence(&handle);
                true
            }
            None => false,
        }
    }

    async fn expire_stale_workers(&self) -> Vec<String> {
        let now = Instant::now();
        let timeout = self.heartbeat_timeout;
        let stale = {
            let workers = self.workers.read().await;
            let mut stale = Vec::new();
            for (session_id, handle) in workers.iter() {
                let last = *handle.last_heartbeat.lock().await;
                if now.duration_since(last) > timeout {
                    stale.push(session_id.clone());
                }
            }
            stale
        };
        for session_id in &stale {
            self.remove_worker(session_id).await;
        }
        stale
    }

    async fn assign(
        &self,
        worker_session_id: &str,
        task_id: String,
        spec: assign_task::Spec,
        delta_target: Option<SessionDeltaTarget>,
    ) -> Result<AssignedTask, AssignmentError> {
        Ok(self
            .reserve(worker_session_id)
            .await?
            .ready(task_id)
            .await?
            .send(spec, delta_target))
    }

    async fn reserve(&self, worker_session_id: &str) -> Result<WorkerSlot<'_>, AssignmentError> {
        let handle = self
            .handle_for(worker_session_id)
            .await
            .ok_or_else(|| AssignmentError::UnknownWorker(worker_session_id.to_string()))?;

        if !self.accepting_workers.load(Ordering::SeqCst) {
            return Err(AssignmentError::Draining(worker_session_id.to_string()));
        }
        if handle.admission_closed.is_cancelled() {
            return Err(AssignmentError::Draining(worker_session_id.to_string()));
        }

        // Queueing is unbounded and cancellation-safe. No state mutex is held
        // while waiting for the bounded wire channel; closing admission wakes
        // every waiter immediately.
        let control_permit = tokio::select! {
            biased;
            _ = handle.admission_closed.cancelled() => {
                return Err(AssignmentError::Draining(worker_session_id.to_string()));
            }
            permit = handle.control_tx.clone().reserve_owned() => {
                permit.map_err(|_| AssignmentError::WorkerUnavailable(worker_session_id.to_string()))?
            }
        };

        Ok(WorkerSlot {
            gateway: self,
            handle,
            permit: control_permit,
        })
    }

    /// Select a healthy worker and enqueue the assignment. Temporary pressure
    /// waits on the worker control channel instead of becoming a transcript
    /// failure.
    async fn assign_available(
        &self,
        adapter: InferenceAdapter,
        task_id: String,
        spec: assign_task::Spec,
        delta_target: Option<SessionDeltaTarget>,
    ) -> Result<AssignedTask, AssignmentError> {
        Ok(self
            .reserve_available(adapter)
            .await?
            .ready(task_id)
            .await?
            .send(spec, delta_target))
    }

    async fn reserve_available(
        &self,
        adapter: InferenceAdapter,
    ) -> Result<WorkerSlot<'_>, AssignmentError> {
        let id = self.select_worker(Some(adapter)).await.ok_or_else(|| {
            AssignmentError::NoCompatibleWorkerConnected(adapter.as_str_name().to_string())
        })?;
        self.reserve(&id).await
    }

    async fn run_worker_stream(
        self: Arc<Self>,
        mut inbound: Streaming<WorkerSessionRequest>,
        control_tx: mpsc::Sender<Result<WorkerSessionResponse, Status>>,
    ) {
        let hello = match inbound.message().await {
            Ok(Some(message)) => match message.body {
                Some(worker_session_request::Body::Hello(hello)) => hello,
                _ => {
                    let _ = control_tx
                        .send(Err(Status::failed_precondition(
                            "first worker frame must be Hello",
                        )))
                        .await;
                    return;
                }
            },
            _ => return,
        };
        if hello.worker_id.trim().is_empty() {
            let _ = control_tx
                .send(Err(Status::invalid_argument("Hello.worker_id is required")))
                .await;
            return;
        }
        if let Err(status) = validate_worker_tool_catalog_hash(&hello.tool_catalog_hash) {
            let _ = control_tx.send(Err(status)).await;
            return;
        }
        if let Err(status) = validate_worker_protocol_revision(hello.protocol_revision) {
            let _ = control_tx.send(Err(status)).await;
            return;
        }

        let adapters = match validated_worker_adapters(&hello.adapters) {
            Ok(adapters) => adapters,
            Err(message) => {
                let _ = control_tx
                    .send(Err(Status::invalid_argument(message)))
                    .await;
                return;
            }
        };
        let worker_id = hello.worker_id;
        let session_id = Uuid::new_v4().to_string();
        let (fence_tx, mut fence_rx) = oneshot::channel::<()>();
        let handle = Arc::new(WorkerHandle::new(
            worker_id,
            session_id.clone(),
            control_tx,
            adapters,
            fence_tx,
        ));
        if let Err(status) = self.register_worker(handle.clone()).await {
            let _ = handle.control_tx.send(Err(status)).await;
            return;
        }

        if send_control(
            &handle,
            worker_session_response::Body::HelloAck(HelloAck {
                worker_session_id: session_id.clone(),
                protocol_revision: RuntimeWorkerProtocolRevision::OrderedContext as i32,
            }),
        )
        .await
        .is_err()
        {
            self.remove_worker(&session_id).await;
            return;
        }

        if self.echo_selftest {
            let inner = self.clone();
            let session = session_id.clone();
            tokio::spawn(async move { inner.run_echo_selftest(session).await });
        }

        loop {
            tokio::select! {
                _ = &mut fence_rx => break,
                message = inbound.message() => match message {
                    Ok(Some(message)) => self.handle_worker_message(&session_id, message).await,
                    _ => break,
                },
            }
        }

        self.remove_worker(&session_id).await;
    }

    async fn handle_worker_message(&self, session_id: &str, message: WorkerSessionRequest) {
        let Some(body) = message.body else {
            return;
        };
        match body {
            // A second Hello on the same stream is a worker bug; the fencing
            // reconnect path is a fresh stream, never this one.
            worker_session_request::Body::Hello(_) => {}
            worker_session_request::Body::Heartbeat(heartbeat) => {
                if let Some(handle) = self.handle_for(session_id).await {
                    *handle.last_heartbeat.lock().await = Instant::now();
                    if DrainState::try_from(heartbeat.drain_state) == Ok(DrainState::Draining) {
                        handle.close_admission().await;
                    }
                }
            }
            worker_session_request::Body::TaskEvent(event) => {
                self.forward_task_event(session_id, event).await;
            }
            worker_session_request::Body::TaskCompleted(completed) => {
                let outcome = match completed.result {
                    Some(task_completed::Result::ModelTurn(result)) => {
                        TaskOutcome::ModelTurn(result)
                    }
                    Some(task_completed::Result::Compaction(result)) => {
                        TaskOutcome::Compaction(result)
                    }
                    None => TaskOutcome::Failed(internal_worker_error(
                        "TaskCompleted carried no result",
                    )),
                };
                self.resolve_task(session_id, &completed.task_id, outcome)
                    .await;
            }
            worker_session_request::Body::TaskFailed(failed) => {
                let outcome = TaskOutcome::Failed(sanitize_worker_error_info(
                    failed
                        .error
                        .unwrap_or_else(|| internal_worker_error("TaskFailed carried no error")),
                ));
                self.resolve_task(session_id, &failed.task_id, outcome)
                    .await;
            }
            worker_session_request::Body::TaskCancelled(cancelled) => {
                self.resolve_task(session_id, &cancelled.task_id, TaskOutcome::Cancelled)
                    .await;
            }
            worker_session_request::Body::GoingAway(_) => {
                if let Some(handle) = self.handle_for(session_id).await {
                    handle.close_admission().await;
                }
            }
        }
    }

    async fn forward_task_event(
        &self,
        session_id: &str,
        event: athena_proto::runtime::worker::v1::TaskEvent,
    ) {
        let Some(handle) = self.handle_for(session_id).await else {
            return;
        };
        let routing = handle
            .tasks()
            .pending
            .get(&event.task_id)
            .map(|task| (task.events.clone(), task.delta_target));
        let Some((sink, delta_target)) = routing else {
            return;
        };
        let Some(inner) = event.event else {
            return;
        };
        let mapped = match inner {
            task_event::Event::TextDelta(delta) => {
                // Session model turns publish deltas straight into the shared
                // runtime-plane buffer in-process; deltas never round-trip
                // through Python. Isolated tasks (no target) fall back to the
                // AssignedTask event channel.
                if let Some(target) = delta_target {
                    self.publish_session_delta(target, &delta.stream_key, &delta.delta)
                        .await;
                    return;
                }
                TaskStreamEvent {
                    seq: event.seq,
                    stream_key: delta.stream_key,
                    delta: delta.delta,
                }
            }
        };
        let _ = sink.send(mapped).await;
    }

    async fn resolve_task(&self, session_id: &str, task_id: &str, outcome: TaskOutcome) {
        let Some(handle) = self.handle_for(session_id).await else {
            return;
        };
        let pending = handle.tasks().pending.remove(task_id);
        if let Some(PendingTask {
            events, completion, ..
        }) = pending
        {
            drop(events);
            let _ = completion.send(outcome);
        }
    }

    /// Assign an `__echo__` model turn to a just-connected worker and print a
    /// marker line with the outcome. Drives the isolated end-to-end smoke only.
    async fn run_echo_selftest(self: Arc<Self>, session_id: String) {
        let spec = ModelTurnSpec {
            inference_target: Some(InferenceTarget {
                thinking: None,
                route_id: "__echo__".to_string(),
                adapter: InferenceAdapter::AnthropicMessages as i32,
                endpoint_url: "http://127.0.0.1/__echo__".to_string(),
                model_key: "__echo__".to_string(),
                auth_scheme: InferenceAuthScheme::None as i32,
                ephemeral_credential: String::new(),
                auth_header_name: String::new(),
            }),
            ..ModelTurnSpec::default()
        };
        let assigned = match self
            .assign(
                &session_id,
                "selftest-echo".to_string(),
                assign_task::Spec::ModelTurn(spec),
                None,
            )
            .await
        {
            Ok(assigned) => assigned,
            Err(err) => {
                println!("{ECHO_SELFTEST_FAIL_MARKER} session={session_id} error={err}");
                return;
            }
        };

        let mut assigned = assigned;
        let mut deltas = String::new();
        while let Some(event) = assigned.events.recv().await {
            deltas.push_str(&event.delta);
        }
        match assigned.outcome().await {
            TaskOutcome::ModelTurn(result) => {
                println!(
                    "{ECHO_SELFTEST_OK_MARKER} session={session_id} deltas={deltas} blocks={}",
                    result.content_blocks.len()
                );
            }
            other => {
                println!("{ECHO_SELFTEST_FAIL_MARKER} session={session_id} outcome={other:?}");
            }
        }
    }
}

/// Fence a worker: stop its inbound loop and resolve every in-flight task as
/// lost. Idempotent — safe to call from disconnect, reconnect, and expiry.
fn fence(handle: &WorkerHandle) {
    // Fence assignment admission before any awaited cleanup so queued channel
    // waiters cannot outlive disconnect, reconnect, expiry, or forced drain.
    handle.signal_admission_closed();
    let pending = {
        let mut tasks = handle.tasks();
        if let Some(fence_tx) = tasks.fence_tx.take() {
            let _ = fence_tx.send(());
        }
        std::mem::take(&mut tasks.pending)
    };
    for PendingTask {
        events, completion, ..
    } in pending.into_values()
    {
        drop(events);
        let _ = completion.send(TaskOutcome::Lost);
    }
}

async fn send_control(
    handle: &WorkerHandle,
    body: worker_session_response::Body,
) -> Result<(), ()> {
    handle
        .control_tx
        .send(Ok(WorkerSessionResponse { body: Some(body) }))
        .await
        .map_err(|_| ())
}

#[tonic::async_trait]
impl RuntimeWorkerGatewayServiceRpc for RuntimeWorkerGateway {
    type WorkerSessionStream = ReceiverStream<Result<WorkerSessionResponse, Status>>;

    async fn worker_session(
        &self,
        request: Request<Streaming<WorkerSessionRequest>>,
    ) -> Result<Response<Self::WorkerSessionStream>, Status> {
        if !self.inner.accepting_workers.load(Ordering::SeqCst) {
            return Err(Status::unavailable("runtime worker gateway is draining"));
        }
        if let Some(rejection) = self.inner.authorize(request.metadata()) {
            return Err(rejection);
        }
        let inbound = request.into_inner();
        let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_BUFFER);
        let inner = self.inner.clone();
        tokio::spawn(async move {
            inner.run_worker_stream(inbound, control_tx).await;
        });
        Ok(Response::new(ReceiverStream::new(control_rx)))
    }
}

/// Serve the runtime worker gateway on `addr`, running a background
/// heartbeat-staleness sweeper for its lifetime.
pub async fn serve_worker_gateway(
    gateway: RuntimeWorkerGateway,
    addr: SocketAddr,
    shutdown: tokio_util::sync::CancellationToken,
) -> Result<(), tonic::transport::Error> {
    let sweeper = gateway.clone();
    let sweeper_shutdown = shutdown.clone();
    let sweeper_task = tokio::spawn(async move {
        tokio::select! {
            _ = sweeper.run_staleness_sweeper(STALENESS_SWEEP_INTERVAL) => {}
            _ = sweeper_shutdown.cancelled() => {}
        }
    });
    let shutdown_gateway = gateway.clone();
    let shutdown_grace = gateway.inner.shutdown_grace;
    let server_shutdown = shutdown.clone();
    let result = Server::builder()
        .add_service(worker_gateway_service(gateway))
        .serve_with_shutdown(addr, async move {
            server_shutdown.cancelled().await;
            let report = shutdown_gateway.drain_all_workers(shutdown_grace).await;
            tracing::info!(
                requested = report.requested,
                graceful = report.graceful,
                forced = report.forced,
                grace_seconds = shutdown_grace.as_secs(),
                "runtime worker gateway drain complete"
            );
        })
        .await;
    sweeper_task.abort();
    let _ = sweeper_task.await;
    result
}

/// The tonic service wrapper, for callers that compose their own server.
pub fn worker_gateway_service(
    gateway: RuntimeWorkerGateway,
) -> RuntimeWorkerGatewayServiceServer<RuntimeWorkerGateway> {
    RuntimeWorkerGatewayServiceServer::new(gateway)
        .max_decoding_message_size(RUNTIME_WORKER_MAX_MESSAGE_BYTES)
        .max_encoding_message_size(RUNTIME_WORKER_MAX_MESSAGE_BYTES)
}

/// In-process scripted-worker hooks for driver integration tests in sibling
/// modules (e.g. turn_driver). Test-only.
#[cfg(test)]
impl RuntimeWorkerGateway {
    pub(crate) async fn test_connect_worker(
        &self,
        worker_id: &str,
    ) -> (
        String,
        mpsc::Receiver<Result<WorkerSessionResponse, Status>>,
    ) {
        self.test_connect_worker_for_adapters(worker_id, &[InferenceAdapter::AnthropicMessages])
            .await
    }

    pub(crate) async fn test_connect_worker_for_adapters(
        &self,
        worker_id: &str,
        adapters: &[InferenceAdapter],
    ) -> (
        String,
        mpsc::Receiver<Result<WorkerSessionResponse, Status>>,
    ) {
        let (control_tx, control_rx) = mpsc::channel(CONTROL_CHANNEL_BUFFER);
        let (fence_tx, _fence_rx) = oneshot::channel();
        let session_id = Uuid::new_v4().to_string();
        let handle = Arc::new(WorkerHandle::new(
            worker_id.to_string(),
            session_id.clone(),
            control_tx,
            adapters.to_vec(),
            fence_tx,
        ));
        self.inner
            .register_worker(handle)
            .await
            .expect("test worker catalog matches the release");
        (session_id, control_rx)
    }

    pub(crate) async fn test_feed(&self, session_id: &str, message: WorkerSessionRequest) {
        self.inner.handle_worker_message(session_id, message).await;
    }
}

#[cfg(test)]
#[path = "gateway_tests.rs"]
mod tests;
