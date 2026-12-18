use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use athena_runtime_plane::{
    ComputeEndpointConnectionGeneration, EndpointRegistry, LiveEventHub, SessionStreamHub,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod registries;
pub use registries::*;
mod wakeups;
pub use wakeups::*;

pub const DEFAULT_SESSION_STREAM_REPLAY_LIMIT: usize = 2_000;
pub const DEFAULT_SESSION_STREAM_SUBSCRIBER_QUEUE_CAPACITY: usize = 1_000;
pub const DEFAULT_LIVE_EVENT_SUBSCRIBER_QUEUE_CAPACITY: usize = 1_000;
pub const DEFAULT_DAEMON_COMMAND_INGRESS_CAPACITY: usize = 10_000;
const COMPUTE_ENDPOINT_LIFECYCLE_STRIPES: usize = 256;

#[derive(Debug)]
struct ComputeEndpointLifecycleCoordinator {
    stripes: [tokio::sync::Mutex<()>; COMPUTE_ENDPOINT_LIFECYCLE_STRIPES],
}

impl Default for ComputeEndpointLifecycleCoordinator {
    fn default() -> Self {
        Self {
            stripes: std::array::from_fn(|_| tokio::sync::Mutex::new(())),
        }
    }
}

impl ComputeEndpointLifecycleCoordinator {
    fn stripe(compute_endpoint_id: Uuid) -> usize {
        let value = compute_endpoint_id.as_u128();
        let folded = value ^ (value >> 64);
        (folded as usize) & (COMPUTE_ENDPOINT_LIFECYCLE_STRIPES - 1)
    }

    async fn lock(&self, compute_endpoint_id: Uuid) -> tokio::sync::MutexGuard<'_, ()> {
        self.stripes[Self::stripe(compute_endpoint_id)].lock().await
    }
}

#[derive(Debug, Clone)]
pub struct LocalComputeEndpointConnection {
    pub connection_id: Uuid,
    pub connection_generation: ComputeEndpointConnectionGeneration,
    pub cancellation: CancellationToken,
}

#[derive(Debug, Clone)]
struct TranscriptRuntimeEntry {
    registration_id: Uuid,
    cancellation: CancellationToken,
    finished: tokio::sync::watch::Receiver<bool>,
}

/// Process-local ownership for transcript driver tasks.
///
/// Durable transcript claims remain the cluster-wide owner. This registry is
/// only the cancellation/join handle for work owned by this process.
#[derive(Debug, Clone, Default)]
pub struct TranscriptRuntimeRegistry {
    entries: Arc<Mutex<HashMap<Uuid, TranscriptRuntimeEntry>>>,
}

/// Drop guard owned by one scheduled transcript task. Completion removes only
/// the exact registration generation, so an old task cannot retire a newer
/// local owner.
pub struct TranscriptRuntimeRegistration {
    registry: TranscriptRuntimeRegistry,
    transcript_id: Uuid,
    registration_id: Uuid,
    cancellation: CancellationToken,
    finished: Option<tokio::sync::watch::Sender<bool>>,
}

impl TranscriptRuntimeRegistration {
    pub fn cancellation(&self) -> CancellationToken {
        self.cancellation.clone()
    }
}

impl Drop for TranscriptRuntimeRegistration {
    fn drop(&mut self) {
        if let Some(finished) = self.finished.take() {
            let _ = finished.send(true);
        }
        if let Ok(mut entries) = self.registry.entries.lock() {
            if entries
                .get(&self.transcript_id)
                .is_some_and(|entry| entry.registration_id == self.registration_id)
            {
                entries.remove(&self.transcript_id);
            }
        }
    }
}

impl TranscriptRuntimeRegistry {
    /// Reserve one process-local transcript owner. Duplicate scheduler scans
    /// observe the existing registration and do not spawn a second task.
    pub fn try_register(&self, transcript_id: Uuid) -> Option<TranscriptRuntimeRegistration> {
        let mut entries = self.entries.lock().ok()?;
        if entries.contains_key(&transcript_id) {
            return None;
        }
        let registration_id = Uuid::new_v4();
        let cancellation = CancellationToken::new();
        let (finished, finished_receiver) = tokio::sync::watch::channel(false);
        entries.insert(
            transcript_id,
            TranscriptRuntimeEntry {
                registration_id,
                cancellation: cancellation.clone(),
                finished: finished_receiver,
            },
        );
        Some(TranscriptRuntimeRegistration {
            registry: self.clone(),
            transcript_id,
            registration_id,
            cancellation,
            finished: Some(finished),
        })
    }

    /// Stop and await every named transcript driver owned by this process.
    /// Missing entries are already drained locally. The durable lifecycle
    /// fence is committed before callers invoke this method, so no replacement
    /// task is admissible.
    pub async fn cancel_and_wait(&self, transcript_ids: &[Uuid]) {
        let entries = self
            .entries
            .lock()
            .map(|entries| {
                transcript_ids
                    .iter()
                    .filter_map(|transcript_id| entries.get(transcript_id).cloned())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        for entry in &entries {
            entry.cancellation.cancel();
        }
        for mut entry in entries {
            if *entry.finished.borrow() {
                continue;
            }
            let _ = entry.finished.changed().await;
        }
    }

    #[cfg(test)]
    fn contains(&self, transcript_id: Uuid) -> bool {
        self.entries
            .lock()
            .map(|entries| entries.contains_key(&transcript_id))
            .unwrap_or(false)
    }
}

/// One fully encoded generated command handed to the durable endpoint outbox.
///
/// Runtime-plane remains transport- and schema-agnostic. The application owner
/// constructs and validates the generated command before enqueueing it; this
/// shared state carries only opaque protobuf bytes plus the routing fence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndpointCommandPersistenceAck {
    /// A matching durable row exists and owns this exact typed command.
    Persisted,
    /// The globally serialized persistence decision proved that this command
    /// ID has no row and the current attempt performed no insert. An identical
    /// retry is safe.
    NotPersisted { message: String },
    /// Durable absence cannot be proved. The row may exist, a commit may have
    /// landed, or another serialized attempt may still resolve the same ID.
    Indeterminate { message: String },
}

#[derive(Debug)]
pub struct EndpointCommandIngress {
    pub command_id: Uuid,
    pub compute_endpoint_id: Uuid,
    pub target_connection_generation: ComputeEndpointConnectionGeneration,
    pub command_proto: Vec<u8>,
    /// Present for commands whose caller requires a post-commit
    /// acknowledgement. Hints omit it and make no durability claim.
    pub persisted: Option<tokio::sync::oneshot::Sender<EndpointCommandPersistenceAck>>,
}

/// One topic/key payload entering the control API's cross-replica live-event
/// transport.
#[derive(Debug, Clone)]
pub struct LiveEventIngress {
    pub topic: String,
    pub key: Uuid,
    pub payload: serde_json::Value,
}

#[derive(Debug, Clone)]
pub struct RuntimePlaneState {
    /// Stable identity for this control-api process. Durable endpoint leases use
    /// it to distinguish socket ownership across replicas.
    pub process_id: Uuid,
    /// Process-scoped cancellation root. Runtime tasks derive their lifetime
    /// from this token so listeners, clocks, and nested run loops drain before
    /// the shared database pool closes.
    pub shutdown: CancellationToken,
    /// Dynamically spawned mutation work that must stop before the shared
    /// database pool closes.
    owned_tasks: Arc<Mutex<OwnedTasks>>,
    pub endpoints: EndpointProjection,
    /// Compute endpoint streams physically terminated by this process.
    /// `endpoints` is a cluster-wide projection; this map is local
    /// ownership and must not be inferred from that projection.
    pub local_compute_endpoint_connections: LocalEndpointConnections,
    /// Per-endpoint serialization for process-local transport adoption and
    /// retirement. The durable generation remains the cluster-wide fence.
    compute_endpoint_lifecycle: Arc<ComputeEndpointLifecycleCoordinator>,
    /// Optional durable command ingress installed by the control API. Tests
    /// retain the in-memory queue path when durable storage is absent.
    pub endpoint_command_ingress:
        Arc<Mutex<Option<tokio::sync::mpsc::Sender<EndpointCommandIngress>>>>,
    pub live_event_ingress: Arc<Mutex<Option<tokio::sync::mpsc::Sender<LiveEventIngress>>>>,
    pub control_wakeups: ControlWakeups,
    /// Capacity-one dirty signal for the durable transcript queue. `Notify`
    /// retains at most one permit, so repeated scheduler hints coalesce without
    /// allocating an in-memory queue. PostgreSQL remains authoritative.
    pub transcript_scheduler_wake: Arc<tokio::sync::Notify>,
    /// Process-local cancellation/join registry for transcript drivers. The
    /// cluster-wide ownership proof is the durable transcript claim.
    pub transcript_runtimes: TranscriptRuntimeRegistry,
    pub session_streams: SessionStreamRegistry,
    pub live_events: LiveEventRegistry,
    /// Low-latency hint for the composition-owned run coordinator. The
    /// coordinator retains API/edition services; runtime state only carries
    /// the storage-agnostic notification primitive.
    pub run_coordinator_wake: Arc<tokio::sync::Notify>,
}

#[derive(Debug, Default)]
struct OwnedTasks {
    draining: bool,
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl Default for RuntimePlaneState {
    fn default() -> Self {
        Self {
            process_id: Uuid::new_v4(),
            shutdown: CancellationToken::new(),
            owned_tasks: Arc::new(Mutex::new(OwnedTasks::default())),
            endpoints: EndpointProjection::default(),
            local_compute_endpoint_connections: LocalEndpointConnections::default(),
            compute_endpoint_lifecycle: Arc::new(ComputeEndpointLifecycleCoordinator::default()),
            endpoint_command_ingress: Arc::new(Mutex::new(None)),
            live_event_ingress: Arc::new(Mutex::new(None)),
            control_wakeups: ControlWakeups::default(),
            transcript_scheduler_wake: Arc::new(tokio::sync::Notify::new()),
            transcript_runtimes: TranscriptRuntimeRegistry::default(),
            session_streams: SessionStreamRegistry::new(
                DEFAULT_SESSION_STREAM_REPLAY_LIMIT,
                DEFAULT_SESSION_STREAM_SUBSCRIBER_QUEUE_CAPACITY,
            ),
            live_events: LiveEventRegistry::new(DEFAULT_LIVE_EVENT_SUBSCRIBER_QUEUE_CAPACITY),
            run_coordinator_wake: Arc::new(tokio::sync::Notify::new()),
        }
    }
}

impl RuntimePlaneState {
    /// Serialize one endpoint's local transport adoption or retirement.
    pub async fn lock_compute_endpoint_lifecycle(
        &self,
        compute_endpoint_id: Uuid,
    ) -> tokio::sync::MutexGuard<'_, ()> {
        self.compute_endpoint_lifecycle
            .lock(compute_endpoint_id)
            .await
    }

    pub fn with_shutdown(shutdown: CancellationToken) -> Self {
        Self {
            shutdown,
            ..Self::default()
        }
    }

    pub fn with_session_stream_replay_limit(session_stream_replay_limit: usize) -> Self {
        Self {
            session_streams: SessionStreamRegistry::new(
                session_stream_replay_limit,
                DEFAULT_SESSION_STREAM_SUBSCRIBER_QUEUE_CAPACITY,
            ),
            ..Self::default()
        }
    }

    /// Admit and register work under the same lock that closes admission.
    /// A rejected future is dropped without ever being polled.
    pub fn spawn_owned<F>(&self, future: F) -> bool
    where
        F: std::future::Future<Output = ()> + Send + 'static,
    {
        let Ok(mut tasks) = self.owned_tasks.lock() else {
            return false;
        };
        if tasks.draining || self.shutdown.is_cancelled() {
            return false;
        }
        tasks.handles.retain(|task| !task.is_finished());
        tasks.handles.push(tokio::spawn(future));
        true
    }

    pub async fn drain_owned_tasks(&self, grace: Duration) -> usize {
        let tasks = self
            .owned_tasks
            .lock()
            .map(|mut tasks| {
                tasks.draining = true;
                self.shutdown.cancel();
                std::mem::take(&mut tasks.handles)
            })
            .unwrap_or_default();
        let count = tasks.len();
        let deadline = tokio::time::Instant::now() + grace;
        for mut task in tasks {
            if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
                task.abort();
                let _ = task.await;
            }
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn injected_shutdown_root_is_shared_by_every_clone() {
        let shutdown = CancellationToken::new();
        let state = RuntimePlaneState::with_shutdown(shutdown.clone());
        let cloned = state.clone();

        shutdown.cancel();

        assert!(state.shutdown.is_cancelled());
        assert!(cloned.shutdown.is_cancelled());
    }

    #[tokio::test]
    async fn owned_tasks_drain_under_the_shared_shutdown_root() {
        let state = RuntimePlaneState::default();
        let shutdown = state.shutdown.clone();
        state.spawn_owned(async move {
            shutdown.cancelled().await;
        });

        state.shutdown.cancel();
        assert_eq!(state.drain_owned_tasks(Duration::from_secs(1)).await, 1);
        assert_eq!(state.drain_owned_tasks(Duration::from_secs(1)).await, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn admission_racing_drain_never_leaves_an_unowned_task() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for _ in 0..32 {
            let state = RuntimePlaneState::default();
            let starts = Arc::new(AtomicUsize::new(0));
            let finishes = Arc::new(AtomicUsize::new(0));
            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let producer = tokio::spawn({
                let state = state.clone();
                let barrier = barrier.clone();
                let starts = starts.clone();
                let finishes = finishes.clone();
                async move {
                    barrier.wait().await;
                    for _ in 0..64 {
                        let starts = starts.clone();
                        let finishes = finishes.clone();
                        let cancellation = state.shutdown.child_token();
                        state.spawn_owned(async move {
                            starts.fetch_add(1, Ordering::SeqCst);
                            cancellation.cancelled().await;
                            finishes.fetch_add(1, Ordering::SeqCst);
                        });
                        tokio::task::yield_now().await;
                    }
                }
            });
            barrier.wait().await;
            state.drain_owned_tasks(Duration::from_secs(1)).await;
            producer.await.unwrap();
            assert_eq!(
                starts.load(Ordering::SeqCst),
                finishes.load(Ordering::SeqCst)
            );
            assert!(!state.spawn_owned(async { panic!("admitted after drain") }));
            assert!(state.owned_tasks.lock().unwrap().handles.is_empty());
        }
    }

    #[tokio::test]
    async fn drain_aborts_and_joins_tasks_that_ignore_cancellation() {
        let state = RuntimePlaneState::default();
        let (started, running) = tokio::sync::oneshot::channel();
        let (guard, stopped) = tokio::sync::oneshot::channel::<()>();
        assert!(state.spawn_owned(async move {
            let _guard = guard;
            started.send(()).unwrap();
            std::future::pending::<()>().await;
        }));
        running.await.unwrap();
        assert_eq!(state.drain_owned_tasks(Duration::ZERO).await, 1);
        assert!(stopped.await.is_err(), "task dropped before drain returned");
    }

    #[tokio::test]
    async fn transcript_runtime_cancel_waits_for_the_exact_local_owner() {
        let registry = TranscriptRuntimeRegistry::default();
        let transcript_id = Uuid::new_v4();
        let registration = registry
            .try_register(transcript_id)
            .expect("register transcript owner");
        assert!(registry.try_register(transcript_id).is_none());
        let cancellation = registration.cancellation();
        let task = tokio::spawn(async move {
            let _registration = registration;
            cancellation.cancelled().await;
        });

        registry.cancel_and_wait(&[transcript_id]).await;
        task.await.expect("join cancelled transcript owner");
        assert!(!registry.contains(transcript_id));
    }

    #[test]
    fn compute_endpoint_lifecycle_gate_is_shared_per_endpoint() {
        let state = RuntimePlaneState::default();
        let endpoint_id = Uuid::from_u128(1);
        let stripe = ComputeEndpointLifecycleCoordinator::stripe(endpoint_id);
        let first = state.compute_endpoint_lifecycle.stripes[stripe]
            .try_lock()
            .expect("first endpoint gate");

        let cloned = state.clone();
        assert!(cloned.compute_endpoint_lifecycle.stripes[stripe]
            .try_lock()
            .is_err());
        let different_stripe = ComputeEndpointLifecycleCoordinator::stripe(Uuid::from_u128(2));
        assert_ne!(stripe, different_stripe);
        let different_endpoint = cloned.compute_endpoint_lifecycle.stripes[different_stripe]
            .try_lock()
            .expect("different endpoint gate should remain independent");
        drop(different_endpoint);

        drop(first);
        let _released = cloned.compute_endpoint_lifecycle.stripes[stripe]
            .try_lock()
            .expect("endpoint gate should be released with its owner");
    }
}
