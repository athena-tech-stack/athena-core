//! Canonical Repo, Session, and Agent application boundary. Ordinary Agents are
//! caller-private; controller-created Agents additionally support exact,
//! read-only lab observation through their Run/node surface.
//!
//! Protobuf and the retained browser adapters decode into these native
//! commands. Persistence, private transcript runtime, authoring placement, and
//! daemon I/O keep their existing owners behind this application layer.

mod agent;
mod application;
mod collection;
mod grpc;
mod inputs;
mod item_page_token;
mod item_stream;
pub(crate) use item_stream::{projected_entry_by_id, projected_turn_entries_after};
#[cfg(test)]
mod item_tests;
mod items;
pub(crate) use inputs::pending_agent_inputs_for_user;
mod lifecycle;
mod mutations;
mod page_token;
mod preparation;
mod reads;
mod reconciliation;
pub(crate) use preparation::{PrepareSessionCommand, SessionPreparationTarget};
mod repo;
mod repo_retirement;
mod repo_usage;
pub use repo::RepoApplication;
pub(crate) use repo::{
    CreateRepoBranchCommand, GetRepoCommand, RepoBranchSource, RepoResource, RequestedRepo,
};
pub(crate) use repo_retirement::RetireRepoBranchCommand;
mod resources;
pub(crate) use resources::begin_session_projection;
mod session;
mod settings;
#[cfg(test)]
mod test_support;
pub(crate) use settings::{session_mutation_store_error, set_authoring_pool_for_user};
mod wait;
#[cfg(test)]
mod wait_tests;

pub use application::SessionApplication;
pub(crate) use application::{
    AddSessionReposCommand, AgentApprovalFileChange, AgentApprovalMode, AgentApprovalRequest,
    AgentApprovalRequestKind, AgentApprovalResponse, AgentAssistantMessage, AgentInterruptReceipt,
    AgentItem, AgentItemContent, AgentItemPageAnchor, AgentLifecycleReceipt, AgentMessageReceipt,
    AgentModelSelection, AgentModelSelector, AgentQuestion, AgentQuestionOption,
    AgentQuestionRequest, AgentQuestionResponse, AgentRequestResponse, AgentRequestResponseReceipt,
    AgentResource, AgentSubmissionOrigin, AgentToolCall, AgentToolResult, AgentTurn,
    AgentTurnStatus, AgentUserMessage, AnswerValue, CloseAgentCommand, CreateAgentCommand,
    CreateSessionCommand, InterruptAgentCommand, ListAgentItemsCommand, ListAgentItemsPage,
    ListAgentsCommand, ListAgentsPage, PublishSessionRepoCommand, ReconcileSessionRepoCommand,
    RenameAgentCommand, RespondToAgentRequestCommand, ResumeAgentCommand, SendMessageCommand,
    SessionOrigin, SessionRepoAuthoring, SessionRepoAuthoringState, SessionRepoReconcileMode,
    SessionRepoResource, SessionResource, SetAgentApprovalModeCommand,
    SetAgentMemoryNamespacesCommand, SetAgentModelCommand, SetAgentRoleCommand,
    SetSessionAuthoringPoolCommand, TurnPendingRequest,
};
pub(crate) use collection::{active_session_row_for_user, list_session_rows_for_user, SessionRow};
pub(crate) use grpc::grpc_services;
pub(crate) use lifecycle::{archive_session_for_caller, lifecycle_store_error};

pub(crate) use grpc::projection::{
    approval_request as encode_approval_request, question_request as encode_question_request,
};
pub(crate) use wait::project_pending_request;

pub(crate) use application::{canonical_digest, validate_idempotency_key};
pub(crate) use reads::{principal, requested_or_action_lab};
