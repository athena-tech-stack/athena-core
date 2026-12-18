//! Runtime/data-plane semantics for Athena's live routing and delivery layer.
//!
//! This crate is intentionally database- and transport-free. It owns the live
//! routing invariants shared by Rust service adapters.

mod compute_summary;
mod endpoint_registry;
mod live_events;
mod repo_tools;
mod session_stream;

pub mod compute_summary_sources;
pub use compute_summary::{
    compute_summary_browser_payload, compute_summary_payload, ComputeBackendSource,
    ComputeBackendSummary, ComputeEndpointSource, ComputeEndpointSummary, ComputeOfflineEndpoint,
    ComputePendingAttemptSource, ComputePoolSlots, ComputePoolSource, ComputePoolSummary,
    ComputeSummaryBrowserPayload, ComputeSummaryFreshness, ComputeSummarySource, ComputeWaitingRun,
    COMPUTE_SUMMARY_LIVE_THRESHOLD_SECONDS, COMPUTE_SUMMARY_OFFLINE_RETENTION_SECONDS,
    COMPUTE_SUMMARY_WAITING_RUN_DETAILS_LIMIT,
};
pub use endpoint_registry::{
    ComputeEndpointConnectionGeneration, EndpointRegistration, EndpointRegistry, EndpointSnapshot,
};
pub use live_events::{
    LiveEventEnvelope, LiveEventHub, LiveEventNext, LiveEventSubscription, LIVE_EVENT_IDLE_SLEEP_MS,
};
pub use repo_tools::{
    materialization_tool_parameters_decision, MaterializationToolParametersDecision,
    MaterializationToolParametersSelection,
};
pub use session_stream::{
    assistant_text_stream_id, is_terminal_session_stream_payload,
    session_assistant_text_commit_stream_payload, session_assistant_text_delta_stream_payload,
    session_assistant_text_delta_stream_payload_for_stream_key,
    session_assistant_text_reset_stream_payload, session_cleared_stream_payload,
    session_compaction_notice_stream_payload, session_directive_claim_plan,
    session_directive_stream_payload, session_entry_stream_payload, session_state_stream_payload,
    session_stream_payload_event_type, session_stream_payload_from_value,
    session_stream_payload_value, ConnectReplay, SessionDirectiveClaimCandidate,
    SessionDirectiveClaimPlan, SessionStreamBuffer, SessionStreamEnvelope, SessionStreamHub,
    SessionStreamNext, SessionStreamPayload, SessionStreamSubscription, SubscriberQueue,
};

use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum RuntimePlaneError {
    #[error("compute endpoint is already registered to a different lab")]
    EndpointIdentityConflict,
    #[error(
        "compute endpoint connection generation {attempted} is older than registered generation {current}"
    )]
    StaleEndpointConnectionGeneration { current: u64, attempted: u64 },
    #[error("compute endpoint generation {generation} observation is stale")]
    StaleEndpointObservation { generation: u64 },
}
