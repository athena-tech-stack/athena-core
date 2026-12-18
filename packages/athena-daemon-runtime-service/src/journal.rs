//! Crash-safe endpoint-local facts.
//!
//! The control server remains authoritative for Runs, sessions, attachments,
//! placement, and scheduling. This journal contains only endpoint-local facts
//! needed to reconcile delivery and clean up physical resources after a crash.
//! Complete command inputs are never stored here; the server's durable command
//! row is their sole replay source.
use std::{
    fs::{self, OpenOptions},
    io,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::{mpsc as std_mpsc, Arc, Mutex},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use fs2::FileExt;
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

mod actor;
mod command_cancellation;
mod maintenance;
mod process_sessions;

use actor::run_actor;
pub(crate) use command_cancellation::{
    CommandStartDisposition, PendingCommandCancellationDisposition,
};
use maintenance::{create_private_directory, now_seconds, open_connection, prune};
pub use process_sessions::EndpointProcessSession;

const DATABASE_FILE: &str = "endpoint-journal.sqlite3";
const LOCK_FILE: &str = "endpoint.lock";
const RETENTION_SECONDS: i64 = 7 * 24 * 60 * 60;
const MAX_DATABASE_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum JournalError {
    #[error("endpoint state directory is unavailable: {0}")]
    Io(#[from] io::Error),
    #[error("endpoint journal failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("another Athena endpoint process already owns {0}")]
    AlreadyRunning(PathBuf),
    #[error("endpoint journal actor stopped")]
    ActorStopped,
    #[error("journal identity conflict: {0}")]
    IdentityConflict(String),
    #[error("endpoint journal upgrade failed: {0}")]
    Upgrade(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EndpointRole {
    Sync,
    Runner,
}

impl EndpointRole {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::Runner => "runner",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionFact {
    pub endpoint_id: String,
    pub boot_id: String,
    pub connection_generation: u64,
    pub transport_session_id: Option<String>,
    pub role: EndpointRole,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ManagedResourceIdentity {
    Process {
        pid: u32,
        process_start_id: String,
        process_group_id: i32,
    },
    Docker {
        docker_host: String,
        container_id: String,
        ownership_label: String,
    },
    Kubernetes {
        target: crate::kubernetes::KubernetesTarget,
        namespace: String,
        name: String,
        uid: String,
    },
}

impl ManagedResourceIdentity {
    fn kind(&self) -> &'static str {
        match self {
            Self::Process { .. } => "process",
            Self::Docker { .. } => "docker",
            Self::Kubernetes { .. } => "kubernetes",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagedResourceKind {
    Process,
    Docker,
    Kubernetes,
}

impl ManagedResourceKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Process => "process",
            Self::Docker => "docker",
            Self::Kubernetes => "kubernetes",
        }
    }

    fn parse(value: &str) -> rusqlite::Result<Self> {
        match value {
            "process" => Ok(Self::Process),
            "docker" => Ok(Self::Docker),
            "kubernetes" => Ok(Self::Kubernetes),
            _ => Err(rusqlite::Error::InvalidQuery),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptResourceOwner {
    pub run_id: String,
    pub node_id: String,
    pub attempt_id: String,
    pub dispatch_id: String,
    pub compute_endpoint_backend_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ResourceOwner {
    Attempt { attempt: AttemptResourceOwner },
    Scanner { command_id: String },
}

impl ResourceOwner {
    pub fn attempt(&self) -> Option<&AttemptResourceOwner> {
        match self {
            Self::Attempt { attempt } => Some(attempt),
            Self::Scanner { .. } => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchIntent {
    pub resource_id: String,
    pub owner: ResourceOwner,
    pub execution_generation: u64,
    pub resource_kind: ManagedResourceKind,
    pub resource_name: Option<String>,
    /// Resolved Docker engine endpoint for an ambiguous Docker launch. This
    /// stays with the cleanup obligation across daemon restarts/context changes.
    pub docker_host: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagedResource {
    pub resource_id: String,
    pub owner: ResourceOwner,
    pub execution_generation: u64,
    pub identity: ManagedResourceIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingLaunch {
    pub intent: LaunchIntent,
    pub resource: Option<ManagedResource>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct PendingCommand {
    pub command_id: String,
    pub digest: String,
    pub endpoint_id: String,
    pub connection_generation: u64,
    pub status: String,
    pub result_id: Option<String>,
    pub result_bytes: Option<Vec<u8>>,
}

impl std::fmt::Debug for PendingCommand {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingCommand")
            .field("command_id", &self.command_id)
            .field("digest", &self.digest)
            .field("endpoint_id", &self.endpoint_id)
            .field("connection_generation", &self.connection_generation)
            .field("status", &self.status)
            .field("result_id", &self.result_id)
            .field(
                "result_bytes_len",
                &self.result_bytes.as_ref().map(Vec::len),
            )
            .finish()
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct PendingEvent {
    pub event_id: String,
    pub digest: String,
    pub event_kind: String,
    pub attempt_id: String,
    pub event_bytes: Vec<u8>,
}

impl std::fmt::Debug for PendingEvent {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PendingEvent")
            .field("event_id", &self.event_id)
            .field("digest", &self.digest)
            .field("event_kind", &self.event_kind)
            .field("attempt_id", &self.attempt_id)
            .field("event_bytes_len", &self.event_bytes.len())
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecoverySnapshot {
    pub connection: Option<ConnectionFact>,
    pub commands: Vec<PendingCommand>,
    pub events: Vec<PendingEvent>,
    pub pending_launches: Vec<PendingLaunch>,
    pub resources: Vec<ManagedResource>,
    pub process_sessions: Vec<EndpointProcessSession>,
}

type JournalResult<T> = Result<T, JournalError>;

enum JournalOperation {
    RecordConnection {
        fact: ConnectionFact,
        response: oneshot::Sender<JournalResult<()>>,
    },
    ClearTransportSession {
        response: oneshot::Sender<JournalResult<()>>,
    },
    AdoptProcessGeneration {
        fact: ConnectionFact,
        response: oneshot::Sender<JournalResult<()>>,
    },
    AcceptCommand {
        command_id: String,
        digest: String,
        endpoint_id: String,
        connection_generation: u64,
        response: oneshot::Sender<JournalResult<()>>,
    },
    MarkCommandRunning {
        command_id: String,
        response: oneshot::Sender<JournalResult<CommandStartDisposition>>,
    },
    CancelPendingCommand {
        command_id: String,
        result_id: String,
        result_bytes: Vec<u8>,
        response: oneshot::Sender<JournalResult<PendingCommandCancellationDisposition>>,
    },
    CompleteCommand {
        command_id: String,
        result_id: String,
        result_bytes: Vec<u8>,
        response: oneshot::Sender<JournalResult<()>>,
    },
    AcknowledgeCommand {
        command_id: String,
        result_id: String,
        response: oneshot::Sender<JournalResult<()>>,
    },
    RetireCommand {
        command_id: String,
        response: oneshot::Sender<JournalResult<()>>,
    },
    BeginProcessSession {
        process_session_id: String,
        tty: bool,
        response: oneshot::Sender<JournalResult<()>>,
    },
    RecordProcessSessionRunning {
        process_session_id: String,
        pid: u32,
        process_start_id: String,
        process_group_id: i32,
        response: oneshot::Sender<JournalResult<()>>,
    },
    RecordProcessSessionTerminal {
        process_session_id: String,
        state: String,
        final_output: Vec<u8>,
        original_output_bytes: u64,
        omitted_output_bytes: u64,
        truncated: bool,
        exit_code: Option<i32>,
        terminal_command_id: Option<String>,
        response: oneshot::Sender<JournalResult<()>>,
    },
    ForgetProcessSession {
        process_session_id: String,
        response: oneshot::Sender<JournalResult<()>>,
    },
    BeginLaunch {
        intent: LaunchIntent,
        response: oneshot::Sender<JournalResult<()>>,
    },
    RecordResource {
        resource: ManagedResource,
        response: oneshot::Sender<JournalResult<()>>,
    },
    LaunchRunning {
        resource_id: String,
        response: oneshot::Sender<JournalResult<()>>,
    },
    LaunchCleaned {
        resource_id: String,
        response: oneshot::Sender<JournalResult<()>>,
    },
    ResourceCleaned {
        resource_id: String,
        response: oneshot::Sender<JournalResult<()>>,
    },
    EnqueueEvent {
        event_id: String,
        digest: String,
        event_kind: String,
        attempt_id: String,
        event_bytes: Vec<u8>,
        response: oneshot::Sender<JournalResult<()>>,
    },
    AcknowledgeEvent {
        event_id: String,
        response: oneshot::Sender<JournalResult<()>>,
    },
    PendingEventCount {
        response: oneshot::Sender<JournalResult<u32>>,
    },
    Recover {
        response: oneshot::Sender<JournalResult<RecoverySnapshot>>,
    },
    Prune {
        response: oneshot::Sender<JournalResult<()>>,
    },
    Shutdown,
}

struct JournalInner {
    state_dir: PathBuf,
    sender: Option<mpsc::Sender<JournalOperation>>,
    thread: Mutex<Option<thread::JoinHandle<()>>>,
}

impl Drop for JournalInner {
    fn drop(&mut self) {
        if let Some(sender) = self.sender.take() {
            let _ = sender.try_send(JournalOperation::Shutdown);
            // Closing the final sender also terminates the actor after any
            // already-queued operations if the bounded queue was full.
            drop(sender);
        }
        if let Ok(thread) = self.thread.get_mut() {
            if let Some(thread) = thread.take() {
                let _ = thread.join();
            }
        }
    }
}

#[derive(Clone)]
pub struct EndpointJournal {
    inner: Arc<JournalInner>,
}

impl std::fmt::Debug for EndpointJournal {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("EndpointJournal")
    }
}

impl EndpointJournal {
    pub fn open(state_dir: impl AsRef<Path>) -> JournalResult<Self> {
        let state_dir = state_dir.as_ref();
        create_private_directory(state_dir)?;
        let state_dir = state_dir.canonicalize()?;
        let lock_path = state_dir.join(LOCK_FILE);
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .open(&lock_path)?;
        lock.try_lock_exclusive()
            .map_err(|_| JournalError::AlreadyRunning(lock_path))?;

        let database_path = state_dir.join(DATABASE_FILE);
        let (sender, receiver) = mpsc::channel(256);
        let (started_sender, started_receiver) = std_mpsc::sync_channel(1);
        let thread = thread::Builder::new()
            .name("athena-endpoint-journal".to_owned())
            .spawn(move || {
                let startup = open_connection(&database_path);
                match startup {
                    Ok(mut connection) => {
                        let _ = started_sender.send(Ok(()));
                        run_actor(&mut connection, receiver, lock);
                    }
                    Err(error) => {
                        let _ = started_sender.send(Err(error));
                    }
                }
            })?;
        started_receiver
            .recv()
            .map_err(|_| JournalError::ActorStopped)??;
        Ok(Self {
            inner: Arc::new(JournalInner {
                state_dir: state_dir.to_owned(),
                sender: Some(sender),
                thread: Mutex::new(Some(thread)),
            }),
        })
    }

    pub(crate) fn state_dir(&self) -> &Path {
        &self.inner.state_dir
    }

    async fn send<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<JournalResult<T>>) -> JournalOperation,
    ) -> JournalResult<T> {
        let (response, received) = oneshot::channel();
        self.inner
            .sender
            .as_ref()
            .ok_or(JournalError::ActorStopped)?
            .send(build(response))
            .await
            .map_err(|_| JournalError::ActorStopped)?;
        received.await.map_err(|_| JournalError::ActorStopped)?
    }

    pub async fn record_connection(&self, fact: ConnectionFact) -> JournalResult<()> {
        self.send(|response| JournalOperation::RecordConnection { fact, response })
            .await
    }

    pub async fn clear_transport_session(&self) -> JournalResult<()> {
        self.send(|response| JournalOperation::ClearTransportSession { response })
            .await
    }

    /// Transfer all still-owned local resources to a newly admitted process
    /// generation before recovery begins. This is one SQLite transaction so a
    /// crash can never leave the connection fact and its physical cleanup
    /// obligations on different generations.
    pub async fn adopt_process_generation(&self, fact: ConnectionFact) -> JournalResult<()> {
        self.send(|response| JournalOperation::AdoptProcessGeneration { fact, response })
            .await
    }

    pub async fn accept_command(
        &self,
        command_id: impl Into<String>,
        digest: impl Into<String>,
        endpoint_id: impl Into<String>,
        connection_generation: u64,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::AcceptCommand {
            command_id: command_id.into(),
            digest: digest.into(),
            endpoint_id: endpoint_id.into(),
            connection_generation,
            response,
        })
        .await
    }

    pub async fn complete_command(
        &self,
        command_id: impl Into<String>,
        result_id: impl Into<String>,
        result_bytes: Vec<u8>,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::CompleteCommand {
            command_id: command_id.into(),
            result_id: result_id.into(),
            result_bytes,
            response,
        })
        .await
    }

    pub async fn acknowledge_command(
        &self,
        command_id: impl Into<String>,
        result_id: impl Into<String>,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::AcknowledgeCommand {
            command_id: command_id.into(),
            result_id: result_id.into(),
            response,
        })
        .await
    }

    /// Apply the server-authoritative reconciliation decision for a local
    /// command, including a stale command that never produced a result.
    pub async fn retire_command(&self, command_id: impl Into<String>) -> JournalResult<()> {
        self.send(|response| JournalOperation::RetireCommand {
            command_id: command_id.into(),
            response,
        })
        .await
    }

    pub async fn record_resource(&self, resource: ManagedResource) -> JournalResult<()> {
        self.send(|response| JournalOperation::RecordResource { resource, response })
            .await
    }

    pub async fn begin_launch(&self, intent: LaunchIntent) -> JournalResult<()> {
        self.send(|response| JournalOperation::BeginLaunch { intent, response })
            .await
    }

    pub async fn mark_launch_running(&self, resource_id: impl Into<String>) -> JournalResult<()> {
        self.send(|response| JournalOperation::LaunchRunning {
            resource_id: resource_id.into(),
            response,
        })
        .await
    }

    pub async fn mark_launch_cleaned(&self, resource_id: impl Into<String>) -> JournalResult<()> {
        self.send(|response| JournalOperation::LaunchCleaned {
            resource_id: resource_id.into(),
            response,
        })
        .await
    }

    pub async fn mark_resource_cleaned(&self, resource_id: impl Into<String>) -> JournalResult<()> {
        self.send(|response| JournalOperation::ResourceCleaned {
            resource_id: resource_id.into(),
            response,
        })
        .await
    }

    pub async fn enqueue_event(
        &self,
        event_id: impl Into<String>,
        digest: impl Into<String>,
        event_kind: impl Into<String>,
        attempt_id: impl Into<String>,
        event_bytes: Vec<u8>,
    ) -> JournalResult<()> {
        self.send(|response| JournalOperation::EnqueueEvent {
            event_id: event_id.into(),
            digest: digest.into(),
            event_kind: event_kind.into(),
            attempt_id: attempt_id.into(),
            event_bytes,
            response,
        })
        .await
    }

    pub async fn acknowledge_event(&self, event_id: impl Into<String>) -> JournalResult<()> {
        self.send(|response| JournalOperation::AcknowledgeEvent {
            event_id: event_id.into(),
            response,
        })
        .await
    }

    pub async fn pending_event_count(&self) -> JournalResult<u32> {
        self.send(|response| JournalOperation::PendingEventCount { response })
            .await
    }

    pub async fn recover(&self) -> JournalResult<RecoverySnapshot> {
        self.send(|response| JournalOperation::Recover { response })
            .await
    }

    pub async fn prune(&self) -> JournalResult<()> {
        self.send(|response| JournalOperation::Prune { response })
            .await
    }
}

fn record_connection(connection: &Connection, fact: ConnectionFact) -> JournalResult<()> {
    let generation = i64::try_from(fact.connection_generation).map_err(|_| {
        JournalError::IdentityConflict("connection generation exceeds SQLite i64".to_owned())
    })?;
    connection.execute(
        "INSERT INTO endpoint_connection (
             singleton, endpoint_id, boot_id, connection_generation,
             transport_session_id, role, updated_at
         ) VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6)
         ON CONFLICT(singleton) DO UPDATE SET
             endpoint_id = excluded.endpoint_id,
             boot_id = excluded.boot_id,
             connection_generation = excluded.connection_generation,
             transport_session_id = excluded.transport_session_id,
             role = excluded.role,
             updated_at = excluded.updated_at",
        params![
            fact.endpoint_id,
            fact.boot_id,
            generation,
            fact.transport_session_id,
            fact.role.as_str(),
            now_seconds(),
        ],
    )?;
    Ok(())
}

fn adopt_process_generation(
    connection: &mut Connection,
    fact: ConnectionFact,
) -> JournalResult<()> {
    let generation = i64::try_from(fact.connection_generation).map_err(|_| {
        JournalError::IdentityConflict("connection generation exceeds SQLite i64".to_owned())
    })?;
    let transaction = connection.transaction()?;
    let previous = transaction
        .query_row(
            "SELECT endpoint_id, connection_generation, role
             FROM endpoint_connection WHERE singleton = 1",
            [],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| {
            JournalError::IdentityConflict(
                "cannot adopt a process generation without a prior connection fact".to_owned(),
            )
        })?;
    if previous.0 != fact.endpoint_id
        || previous.2 != fact.role.as_str()
        || previous.1 <= 0
        || generation < previous.1
    {
        return Err(JournalError::IdentityConflict(
            "new process generation does not extend the durable endpoint identity".to_owned(),
        ));
    }
    let mismatched_launches: i64 = transaction.query_row(
        "SELECT count(*) FROM launch_intents
         WHERE state != 'cleaned' AND execution_generation != ?1",
        [previous.1],
        |row| row.get(0),
    )?;
    let mismatched_resources: i64 = transaction.query_row(
        "SELECT count(*) FROM managed_resources
         WHERE cleanup_required = 1 AND execution_generation != ?1",
        [previous.1],
        |row| row.get(0),
    )?;
    if mismatched_launches != 0 || mismatched_resources != 0 {
        return Err(JournalError::IdentityConflict(
            "local resources do not share the prior connection generation".to_owned(),
        ));
    }
    let pending_commands = {
        let mut statement = transaction.prepare(
            "SELECT command_id, endpoint_id, connection_generation
             FROM command_receipts WHERE status != 'acknowledged'",
        )?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows
    };
    for (command_id, endpoint_id, command_generation) in &pending_commands {
        if endpoint_id != &fact.endpoint_id || *command_generation != previous.1 {
            return Err(JournalError::IdentityConflict(format!(
                "pending command {command_id} does not share the prior endpoint generation"
            )));
        }
    }
    let timestamp = now_seconds();
    transaction.execute(
        "UPDATE launch_intents
         SET execution_generation = ?1, updated_at = ?2
         WHERE state != 'cleaned'",
        params![generation, timestamp],
    )?;
    transaction.execute(
        "UPDATE managed_resources
         SET execution_generation = ?1, updated_at = ?2
         WHERE cleanup_required = 1",
        params![generation, timestamp],
    )?;
    for (command_id, _, _) in pending_commands {
        transaction.execute(
            "UPDATE command_receipts
             SET connection_generation = ?2
             WHERE command_id = ?1 AND status != 'acknowledged'",
            params![command_id, generation],
        )?;
    }
    transaction.execute(
        "UPDATE endpoint_connection
         SET boot_id = ?1, connection_generation = ?2,
             transport_session_id = NULL, updated_at = ?3
         WHERE singleton = 1",
        params![fact.boot_id, generation, timestamp],
    )?;
    transaction.commit()?;
    Ok(())
}

fn accept_command(
    connection: &mut Connection,
    command_id: &str,
    digest: &str,
    endpoint_id: &str,
    connection_generation: u64,
) -> JournalResult<()> {
    let generation = i64::try_from(connection_generation).map_err(|_| {
        JournalError::IdentityConflict("command generation exceeds SQLite i64".to_owned())
    })?;
    let transaction = connection.transaction()?;
    let existing = transaction
        .query_row(
            "SELECT digest, endpoint_id, connection_generation
             FROM command_receipts WHERE command_id = ?1",
            [command_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            },
        )
        .optional()?;
    if let Some((stored_digest, stored_endpoint, stored_generation)) = existing {
        if stored_digest != digest
            || stored_endpoint != endpoint_id
            || stored_generation != generation
        {
            return Err(JournalError::IdentityConflict(format!(
                "command {command_id} was replayed with different identity"
            )));
        }
        transaction.commit()?;
        return Ok(());
    }
    transaction.execute(
        "INSERT INTO command_receipts (
             command_id, digest, endpoint_id, connection_generation,
             status, accepted_at
         ) VALUES (?1, ?2, ?3, ?4, 'accepted', ?5)",
        params![command_id, digest, endpoint_id, generation, now_seconds()],
    )?;
    transaction.commit()?;
    Ok(())
}

fn complete_command(
    connection: &mut Connection,
    command_id: &str,
    result_id: &str,
    result_bytes: &[u8],
) -> JournalResult<()> {
    if result_id.is_empty() || result_bytes.is_empty() {
        return Err(JournalError::IdentityConflict(
            "completed command requires its stable result".to_owned(),
        ));
    }
    let transaction = connection.transaction()?;
    let existing = transaction
        .query_row(
            "SELECT status, result_id, result_bytes
             FROM command_receipts WHERE command_id = ?1",
            [command_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<Vec<u8>>>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((status, stored_result_id, stored_result_bytes)) = existing else {
        return Err(JournalError::IdentityConflict(format!(
            "unknown command {command_id}"
        )));
    };
    if let (Some(stored_id), Some(stored_bytes)) = (stored_result_id, stored_result_bytes) {
        if stored_id != result_id || stored_bytes != result_bytes {
            return Err(JournalError::IdentityConflict(format!(
                "command {command_id} was completed with a different result"
            )));
        }
        transaction.commit()?;
        return Ok(());
    }
    if status != "running" {
        return Err(JournalError::IdentityConflict(format!(
            "command {command_id} cannot complete from {status}"
        )));
    }
    transaction.execute(
        "UPDATE command_receipts
         SET status = 'completed', result_id = ?2, result_bytes = ?3,
             completed_at = COALESCE(completed_at, ?4)
         WHERE command_id = ?1",
        params![command_id, result_id, result_bytes, now_seconds()],
    )?;
    transaction.commit()?;
    Ok(())
}

fn acknowledge_command(
    connection: &mut Connection,
    command_id: &str,
    result_id: &str,
) -> JournalResult<()> {
    let timestamp = now_seconds();
    let transaction = connection.transaction()?;
    let affected = transaction.execute(
        "UPDATE command_receipts
         SET status = 'acknowledged',
             acknowledged_at = COALESCE(acknowledged_at, ?3)
         WHERE command_id = ?1
           AND result_id = ?2
           AND status IN ('completed', 'acknowledged')",
        params![command_id, result_id, timestamp],
    )?;
    if affected == 0 {
        return Err(JournalError::IdentityConflict(format!(
            "command {command_id} acknowledgement does not match its durable result"
        )));
    }
    // A terminal process handle is evictable only after the server has
    // acknowledged the exact durable result carrying its bounded projection.
    transaction.execute(
        "DELETE FROM process_sessions WHERE terminal_command_id = ?1",
        [command_id],
    )?;
    transaction.commit()?;
    Ok(())
}

fn retire_command(connection: &mut Connection, command_id: &str) -> JournalResult<()> {
    let timestamp = now_seconds();
    let transaction = connection.transaction()?;
    let affected = transaction.execute(
        "UPDATE command_receipts
         SET status = 'acknowledged',
             acknowledged_at = COALESCE(acknowledged_at, ?2)
         WHERE command_id = ?1",
        params![command_id, timestamp],
    )?;
    if affected == 0 {
        return Err(JournalError::IdentityConflict(format!(
            "unknown command {command_id}"
        )));
    }
    transaction.execute(
        "DELETE FROM process_sessions WHERE terminal_command_id = ?1",
        [command_id],
    )?;
    transaction.commit()?;
    Ok(())
}

fn begin_launch(connection: &mut Connection, intent: LaunchIntent) -> JournalResult<()> {
    match &intent.owner {
        ResourceOwner::Attempt { attempt } if intent.resource_id == attempt.dispatch_id => {}
        ResourceOwner::Scanner { command_id }
            if intent.resource_kind == ManagedResourceKind::Docker
                && uuid::Uuid::parse_str(command_id)
                    .is_ok_and(|id| id.to_string() == *command_id)
                && uuid::Uuid::parse_str(&intent.resource_id)
                    .is_ok_and(|id| id.to_string() == intent.resource_id) => {}
        _ => {
            return Err(JournalError::IdentityConflict(
                "invalid resource owner".into(),
            ))
        }
    }
    let owner_json = serde_json::to_string(&intent.owner)
        .map_err(|error| JournalError::IdentityConflict(error.to_string()))?;
    if intent.resource_kind == ManagedResourceKind::Kubernetes {
        return Err(JournalError::IdentityConflict(
            "Kubernetes resources are supervised by the control plane, not the local journal"
                .into(),
        ));
    }
    match (
        intent.resource_kind,
        intent.resource_name.as_deref(),
        intent.docker_host.as_deref(),
    ) {
        (ManagedResourceKind::Process, None, None) => {}
        (ManagedResourceKind::Docker, Some(name), Some(host))
            if !name.is_empty()
                && name.trim() == name
                && !host.is_empty()
                && host.trim() == host => {}
        _ => {
            return Err(JournalError::IdentityConflict(
                "launch intent has an invalid physical resource selector".to_owned(),
            ))
        }
    }
    let generation = i64::try_from(intent.execution_generation).map_err(|_| {
        JournalError::IdentityConflict("execution generation exceeds SQLite i64".to_owned())
    })?;
    let transaction = connection.transaction()?;
    let existing = transaction
        .query_row(
            "SELECT owner_json, execution_generation, resource_kind, resource_name,
                docker_host, state
         FROM launch_intents WHERE resource_id = ?1",
            [&intent.resource_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, String>(5)?,
                ))
            },
        )
        .optional()?;
    if let Some(existing) = existing {
        if existing.0 != owner_json
            || existing.1 != generation
            || existing.2 != intent.resource_kind.as_str()
            || existing.3 != intent.resource_name
            || existing.4 != intent.docker_host
        {
            return Err(JournalError::IdentityConflict(format!(
                "launch {} was replayed with different identity",
                intent.resource_id
            )));
        }
        if existing.5 == "cleaned" {
            transaction.execute(
                "DELETE FROM managed_resources WHERE resource_id = ?1",
                [&intent.resource_id],
            )?;
            transaction.execute("UPDATE launch_intents SET state = 'launching', updated_at = ?2 WHERE resource_id = ?1",
                params![intent.resource_id, now_seconds()])?;
        }
        transaction.commit()?;
        return Ok(());
    }
    transaction.execute(
        "INSERT INTO launch_intents (resource_id, owner_json, execution_generation,
             resource_kind, resource_name, docker_host, state, created_at, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'launching', ?7, ?7)",
        params![
            intent.resource_id,
            owner_json,
            generation,
            intent.resource_kind.as_str(),
            intent.resource_name,
            intent.docker_host,
            now_seconds()
        ],
    )?;
    transaction.commit()?;
    Ok(())
}

fn record_resource(connection: &mut Connection, resource: ManagedResource) -> JournalResult<()> {
    if matches!(
        resource.identity,
        ManagedResourceIdentity::Kubernetes { .. }
    ) {
        return Err(JournalError::IdentityConflict(
            "Kubernetes resources are supervised by the control plane, not the local journal"
                .into(),
        ));
    }
    let identity_json = serde_json::to_string(&resource.identity)
        .map_err(|error| JournalError::IdentityConflict(error.to_string()))?;
    let owner_json = serde_json::to_string(&resource.owner)
        .map_err(|error| JournalError::IdentityConflict(error.to_string()))?;
    let generation = i64::try_from(resource.execution_generation).map_err(|_| {
        JournalError::IdentityConflict("execution generation exceeds SQLite i64".into())
    })?;
    let docker_host = match &resource.identity {
        ManagedResourceIdentity::Docker { docker_host, .. } => Some(docker_host.clone()),
        _ => None,
    };
    let transaction = connection.transaction()?;
    let intent = transaction
        .query_row(
            "SELECT owner_json, execution_generation, resource_kind, docker_host, state
         FROM launch_intents WHERE resource_id = ?1",
            [&resource.resource_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .optional()?
        .ok_or_else(|| {
            JournalError::IdentityConflict(format!(
                "resource {} has no durable launch intent",
                resource.resource_id
            ))
        })?;
    if intent.0 != owner_json
        || intent.1 != generation
        || intent.2 != resource.identity.kind()
        || intent.3 != docker_host
        || !matches!(intent.4.as_str(), "launching" | "created")
    {
        return Err(JournalError::IdentityConflict(format!(
            "resource {} does not match its launch intent",
            resource.resource_id
        )));
    }
    let existing = transaction
        .query_row(
            "SELECT owner_json, execution_generation, resource_kind, identity_json
         FROM managed_resources WHERE resource_id = ?1",
            [&resource.resource_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                ))
            },
        )
        .optional()?;
    if let Some(existing) = existing {
        if existing
            != (
                owner_json,
                generation,
                resource.identity.kind().to_owned(),
                identity_json,
            )
        {
            return Err(JournalError::IdentityConflict(format!(
                "resource {} was replayed with different identity",
                resource.resource_id
            )));
        }
        transaction.execute("UPDATE managed_resources SET cleanup_required = 1, updated_at = ?2 WHERE resource_id = ?1",
            params![resource.resource_id, now_seconds()])?;
    } else {
        transaction.execute(
            "INSERT INTO managed_resources (resource_id, owner_json, execution_generation,
                 resource_kind, identity_json, cleanup_required, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, ?6)",
            params![
                resource.resource_id,
                owner_json,
                generation,
                resource.identity.kind(),
                identity_json,
                now_seconds()
            ],
        )?;
    }
    transaction.execute(
        "UPDATE launch_intents SET state = 'created', updated_at = ?2 WHERE resource_id = ?1",
        params![resource.resource_id, now_seconds()],
    )?;
    transaction.commit()?;
    Ok(())
}

fn mark_launch_running(connection: &mut Connection, resource_id: &str) -> JournalResult<()> {
    let transaction = connection.transaction()?;
    let state = transaction
        .query_row(
            "SELECT state FROM launch_intents WHERE resource_id = ?1",
            [resource_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .ok_or_else(|| {
            JournalError::IdentityConflict(format!("unknown launch intent {resource_id}"))
        })?;
    if state == "running" {
        transaction.commit()?;
        return Ok(());
    }
    if state != "created" {
        return Err(JournalError::IdentityConflict(format!(
            "launch {resource_id} cannot run from state {state}"
        )));
    }
    let has_resource = transaction.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM managed_resources
             WHERE resource_id = ?1 AND cleanup_required = 1
         )",
        [resource_id],
        |row| row.get::<_, bool>(0),
    )?;
    if !has_resource {
        return Err(JournalError::IdentityConflict(format!(
            "launch {resource_id} has no managed resource"
        )));
    }
    transaction.execute(
        "UPDATE launch_intents
         SET state = 'running', updated_at = ?2
         WHERE resource_id = ?1",
        params![resource_id, now_seconds()],
    )?;
    transaction.commit()?;
    Ok(())
}

fn mark_launch_cleaned(connection: &mut Connection, resource_id: &str) -> JournalResult<()> {
    let transaction = connection.transaction()?;
    let affected = transaction.execute(
        "UPDATE launch_intents
         SET state = 'cleaned', updated_at = ?2
         WHERE resource_id = ?1",
        params![resource_id, now_seconds()],
    )?;
    if affected == 0 {
        return Err(JournalError::IdentityConflict(format!(
            "unknown launch intent {resource_id}"
        )));
    }
    transaction.execute(
        "UPDATE managed_resources
         SET cleanup_required = 0, updated_at = ?2
         WHERE resource_id = ?1",
        params![resource_id, now_seconds()],
    )?;
    transaction.commit()?;
    Ok(())
}

fn enqueue_event(
    connection: &mut Connection,
    event_id: &str,
    digest: &str,
    event_kind: &str,
    attempt_id: &str,
    event_bytes: &[u8],
) -> JournalResult<()> {
    if event_bytes.is_empty() {
        return Err(JournalError::IdentityConflict(
            "outbox event payload is empty".to_owned(),
        ));
    }
    let transaction = connection.transaction()?;
    let existing = transaction
        .query_row(
            "SELECT digest, event_kind, attempt_id, event_bytes
             FROM delivery_outbox WHERE event_id = ?1",
            [event_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                ))
            },
        )
        .optional()?;
    if let Some(existing) = existing {
        let expected = (
            digest.to_owned(),
            event_kind.to_owned(),
            attempt_id.to_owned(),
            event_bytes.to_vec(),
        );
        if existing != expected {
            return Err(JournalError::IdentityConflict(format!(
                "event {event_id} was replayed with different identity"
            )));
        }
        transaction.commit()?;
        return Ok(());
    }
    transaction.execute(
        "INSERT INTO delivery_outbox (
             event_id, digest, event_kind, attempt_id, event_bytes, status, persisted_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, 'pending', ?6)",
        params![
            event_id,
            digest,
            event_kind,
            attempt_id,
            event_bytes,
            now_seconds()
        ],
    )?;
    transaction.commit()?;
    Ok(())
}

fn parse_json_column<T: serde::de::DeserializeOwned>(
    json: &str,
    index: usize,
) -> rusqlite::Result<T> {
    serde_json::from_str(json).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            index,
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })
}

fn json_column<T: serde::de::DeserializeOwned>(
    row: &rusqlite::Row<'_>,
    index: usize,
) -> rusqlite::Result<T> {
    parse_json_column(&row.get::<_, String>(index)?, index)
}

fn recover(connection: &Connection) -> JournalResult<RecoverySnapshot> {
    let connection_fact = connection
        .query_row(
            "SELECT endpoint_id, boot_id, connection_generation,
                    transport_session_id, role
             FROM endpoint_connection WHERE singleton = 1",
            [],
            |row| {
                let generation = row.get::<_, i64>(2)?;
                let role = match row.get::<_, String>(4)?.as_str() {
                    "sync" => EndpointRole::Sync,
                    "runner" => EndpointRole::Runner,
                    _ => return Err(rusqlite::Error::InvalidQuery),
                };
                Ok(ConnectionFact {
                    endpoint_id: row.get(0)?,
                    boot_id: row.get(1)?,
                    connection_generation: u64::try_from(generation)
                        .map_err(|_| rusqlite::Error::InvalidQuery)?,
                    transport_session_id: row.get(3)?,
                    role,
                })
            },
        )
        .optional()?;

    let mut command_statement = connection.prepare(
        "SELECT command_id, digest, endpoint_id,
                connection_generation, status, result_id, result_bytes
         FROM command_receipts
         WHERE status != 'acknowledged'
         ORDER BY accepted_at, command_id",
    )?;
    let commands = command_statement
        .query_map([], |row| {
            Ok(PendingCommand {
                command_id: row.get(0)?,
                digest: row.get(1)?,
                endpoint_id: row.get(2)?,
                connection_generation: u64::try_from(row.get::<_, i64>(3)?)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?,
                status: row.get(4)?,
                result_id: row.get(5)?,
                result_bytes: row.get(6)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut event_statement = connection.prepare(
        "SELECT event_id, digest, event_kind, attempt_id, event_bytes
         FROM delivery_outbox
         WHERE status != 'acknowledged'
         ORDER BY rowid",
    )?;
    let events = event_statement
        .query_map([], |row| {
            Ok(PendingEvent {
                event_id: row.get(0)?,
                digest: row.get(1)?,
                event_kind: row.get(2)?,
                attempt_id: row.get(3)?,
                event_bytes: row.get(4)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let mut pending_launch_statement = connection.prepare(
        "SELECT intent.resource_id, intent.owner_json, intent.execution_generation,
                intent.resource_kind, intent.resource_name, intent.docker_host,
                resource.identity_json
         FROM launch_intents AS intent
         LEFT JOIN managed_resources AS resource ON resource.resource_id = intent.resource_id
          AND resource.cleanup_required = 1
         WHERE intent.state IN ('launching', 'created')
         ORDER BY intent.created_at, intent.resource_id",
    )?;
    let pending_launches = pending_launch_statement
        .query_map([], |row| {
            let intent = LaunchIntent {
                resource_id: row.get(0)?,
                owner: json_column(row, 1)?,
                execution_generation: u64::try_from(row.get::<_, i64>(2)?)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?,
                resource_kind: ManagedResourceKind::parse(&row.get::<_, String>(3)?)?,
                resource_name: row.get(4)?,
                docker_host: row.get(5)?,
            };
            let resource = row
                .get::<_, Option<String>>(6)?
                .map(|json| {
                    Ok::<_, rusqlite::Error>(ManagedResource {
                        resource_id: intent.resource_id.clone(),
                        owner: intent.owner.clone(),
                        execution_generation: intent.execution_generation,
                        identity: parse_json_column(&json, 6)?,
                    })
                })
                .transpose()?;
            Ok(PendingLaunch { intent, resource })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let mut resource_statement = connection.prepare(
        "SELECT resource.resource_id, resource.owner_json, resource.execution_generation, resource.identity_json
         FROM managed_resources AS resource JOIN launch_intents AS intent USING (resource_id)
         WHERE resource.cleanup_required = 1 AND intent.state = 'running'
         ORDER BY resource.created_at, resource.resource_id",
    )?;
    let resources = resource_statement
        .query_map([], |row| {
            Ok(ManagedResource {
                resource_id: row.get(0)?,
                owner: json_column(row, 1)?,
                execution_generation: u64::try_from(row.get::<_, i64>(2)?)
                    .map_err(|_| rusqlite::Error::InvalidQuery)?,
                identity: json_column(row, 3)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;

    let process_sessions = process_sessions::recover(connection)?;

    Ok(RecoverySnapshot {
        connection: connection_fact,
        commands,
        events,
        pending_launches,
        resources,
        process_sessions,
    })
}

#[cfg(test)]
#[path = "journal/tests.rs"]
mod tests;
