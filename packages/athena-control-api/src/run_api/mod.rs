//! Canonical language-neutral Run application and Protobuf transport.
//!
//! Core lifecycle, launch-source, scheduling, output, metric, and control
//! semantics remain owned by their existing domain/store modules. This module
//! coordinates those owners behind one typed application boundary.

mod application;
mod grpc;
pub(crate) mod grpc_support;
mod mutations;
mod profiles;
mod wire;

pub(crate) use wire::decode_profile_json;
pub(crate) use wire::deserialize_node_target;
pub(crate) use wire::{decode_gate, encode_agent_approval_mode};
mod wire_events;
mod wire_profile;

pub(crate) use crate::ApplicationError;
pub use application::launch::RunLaunchServices;
pub(crate) use application::{
    launch, load_run_input_output_values, new_run_input_value, EventOrder, EventPage, EventQuery,
    EventWatchQuery, EventWatchStart, LaunchAuthority, LaunchProvenance, LaunchRunRequest,
    RequestedRunSource, RunApplication, RunCaller, RunProfileSelection, RuntimeInput,
};
pub(crate) use grpc::encode_run_event;
pub(crate) use grpc::grpc_services;
pub use grpc::{run_api_services_from_parts, RunGrpcAdapter, RunGrpcServices};
pub(crate) use mutations::{
    launch_admission_error, unresolved_launch_error, unresolved_launch_store_error,
    HeldNodeReleaseSource, RunMutationApplication,
};
pub(crate) use profiles::{RunProfileApplication, RunProfileImport};
pub use wire::decode_value as decode_proto_value;
pub(crate) use wire::timestamp as proto_timestamp;
pub(crate) use wire_profile::encode_profile_spec;
pub(crate) use wire_profile::encode_value as encode_json_value;
pub use wire_profile::encode_value as encode_proto_value;
pub(crate) use wire_profile::{encode_gate_action, encode_gate_predicate};
pub(crate) use wire_profile::{encode_node_launch_policy, encode_workflow_launch_policy};
