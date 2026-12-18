//! Runtime worker gateway.
//!
//! This module hosts the Rust side of the typed gRPC boundary to the stateless
//! Python provider runtime worker. control-api owns the tonic *server*; the
//! worker dials out to it and keeps one long-lived bidirectional stream. The
//! worker only emits observations and results — Rust decides and persists all
//! durable state.
//!
//! Registry model: connected workers are keyed by a fresh per-connection
//! `worker_session_id` fencing token minted at Hello time. A reconnect (a new
//! Hello for the same `worker_id`) mints a new token and fences the prior
//! stream; every task still in flight on the fenced stream resolves as lost.
//! The same lost-resolution runs on disconnect and on heartbeat-staleness
//! expiry, so a dropped worker never leaves an assignment hanging forever.

mod convert;
mod gateway;

pub use convert::inference_adapter_from_storage;
pub(crate) use convert::{
    inference_adapter_storage_name, inference_auth_scheme_from_storage, json_object_to_value,
    json_to_object,
};
pub use gateway::{
    serve_worker_gateway, worker_gateway_service, AssignedTask, AssignmentError, GatewayOptions,
    RuntimeWorkerGateway, SessionDeltaTarget, TaskOutcome, TaskStreamEvent, WorkerDrainReport,
    DEFAULT_HEARTBEAT_TIMEOUT, DEFAULT_WORKER_DRAIN_GRACE, ECHO_SELFTEST_FAIL_MARKER,
    ECHO_SELFTEST_OK_MARKER, MODULE_OWNER, PYTHON_WORKER_MUST_NOT_OWN, PYTHON_WORKER_OWNS,
    RUNTIME_WORKER_GRPC_SERVICE, WORKER_TOKEN_HEADER,
};
