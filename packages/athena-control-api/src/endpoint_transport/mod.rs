//! Typed endpoint transport.
//!
//! The Rust control plane hosts this tonic service and customer endpoints dial
//! out. The service owns stream admission and transport fencing only; durable
//! command, attempt, placement, and Run decisions remain behind explicit
//! authority/sink traits.

mod application;
mod attempt_codec;
pub(crate) mod command_bus;
mod durable;
pub(crate) mod error_projection;
mod gateway;
mod resource_validation;
mod session_io;
mod waiters;

pub(crate) use application::{
    decode_json_document, encode_json_document, resolve_materialization_fence,
    REPOSITORY_TOOL_DOCUMENT_CODEC,
};
pub use athena_proto::endpoint_command_payload_digest;
pub(crate) use attempt_codec::decode_block_completion;
pub(crate) use command_bus::{
    build_endpoint_command, current_connection_generation, endpoint_command_id,
    endpoint_command_round_trip, EndpointCommandRoundTripFailure,
};
pub use durable::PgEndpointDurableSink;
pub(crate) use gateway::validate_command_result;
pub use gateway::{
    endpoint_gateway_service, ActiveEndpointConnection, AuthenticatedEndpoint, EndpointDurableSink,
    EndpointGateway, EndpointGatewayOptions, EndpointIngressError, EndpointSessionAuthority,
    EndpointSessionIdentity, PgEndpointSessionAuthority, ENDPOINT_GATEWAY_GRPC_SERVICE,
    ENDPOINT_SESSION_BUFFER, ENDPOINT_TOKEN_HEADER,
};
pub(crate) use waiters::{
    abandon_local_response_waiter, drain_local_response_waiters, register_local_response_waiter,
    take_local_response_waiter,
};
pub use waiters::{new_response_waiters, EndpointResponseWaiters};

pub const MODULE_OWNER: &str =
    "typed outbound endpoint gRPC admission, fencing, replay, and acknowledgements";

pub(crate) fn failure_outcome_is_unknown(failure: &athena_proto::common::v1::Failure) -> bool {
    athena_proto::common::v1::FailureCertainty::try_from(failure.certainty).ok()
        == Some(athena_proto::common::v1::FailureCertainty::Unknown)
}

/// Canonical Git object IDs accepted from endpoint-owned Git operations.
/// SHA-1 and SHA-256 repositories produce 40- and 64-hex object IDs.
pub(crate) fn is_canonical_git_commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

#[cfg(test)]
mod tests;
