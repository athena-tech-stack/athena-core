//! Process-local completion waiters for durable endpoint commands.
//!
//! The waiter is only a latency optimization for the API request currently
//! owned by this replica. PostgreSQL command/result rows remain authoritative,
//! so another replica may persist the result and this replica's result pump
//! will still resolve the waiter.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use athena_proto::runtime::endpoint::v1::CommandResult;
use athena_runtime_plane::ComputeEndpointConnectionGeneration;
use athena_runtime_plane_service::state::RuntimePlaneState;
use tokio::sync::oneshot;
use uuid::Uuid;

pub struct EndpointResponseWaiter {
    compute_endpoint_id: Uuid,
    connection_generation: ComputeEndpointConnectionGeneration,
    sender: oneshot::Sender<CommandResult>,
}

impl EndpointResponseWaiter {
    /// Complete a waiter with the generated result received for its durable
    /// command. This keeps the sender private while allowing focused transport
    /// fixtures to exercise the same typed boundary as the result pump.
    pub fn send(self, result: CommandResult) -> Result<(), CommandResult> {
        self.sender.send(result)
    }
}

pub type EndpointResponseWaiters = Arc<Mutex<HashMap<Uuid, EndpointResponseWaiter>>>;

pub fn new_response_waiters() -> EndpointResponseWaiters {
    Arc::new(Mutex::new(HashMap::new()))
}

pub(crate) fn register_local_response_waiter(
    response_waiters: &EndpointResponseWaiters,
    command_id: Uuid,
    compute_endpoint_id: Uuid,
    connection_generation: ComputeEndpointConnectionGeneration,
    sender: oneshot::Sender<CommandResult>,
) -> Result<(), String> {
    let mut waiters = response_waiters
        .lock()
        .map_err(|_| "endpoint response waiter registry is unavailable".to_owned())?;
    match waiters.entry(command_id) {
        std::collections::hash_map::Entry::Vacant(entry) => {
            entry.insert(EndpointResponseWaiter {
                compute_endpoint_id,
                connection_generation,
                sender,
            });
            Ok(())
        }
        std::collections::hash_map::Entry::Occupied(_) => Err(format!(
            "endpoint command {command_id} already has a local waiter"
        )),
    }
}

pub(crate) fn abandon_local_response_waiter(
    response_waiters: &EndpointResponseWaiters,
    command_id: Uuid,
) {
    if let Ok(mut waiters) = response_waiters.lock() {
        waiters.remove(&command_id);
    }
}

pub(crate) fn drain_local_response_waiters(
    response_waiters: &EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: ComputeEndpointConnectionGeneration,
) {
    if let Ok(mut waiters) = response_waiters.lock() {
        waiters.retain(|_, waiter| {
            waiter.compute_endpoint_id != compute_endpoint_id
                || waiter.connection_generation != connection_generation
        });
    }
}

pub(crate) fn take_local_response_waiter(
    _runtime: &RuntimePlaneState,
    response_waiters: &EndpointResponseWaiters,
    compute_endpoint_id: Uuid,
    connection_generation: &ComputeEndpointConnectionGeneration,
    command_id: Uuid,
) -> Option<oneshot::Sender<CommandResult>> {
    let mut waiters = response_waiters.lock().ok()?;
    let waiter = waiters.get(&command_id)?;
    if waiter.compute_endpoint_id != compute_endpoint_id
        || &waiter.connection_generation != connection_generation
    {
        return None;
    }
    waiters.remove(&command_id).map(|waiter| waiter.sender)
}
