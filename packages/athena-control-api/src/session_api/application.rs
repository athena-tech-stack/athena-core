use std::{collections::BTreeMap, sync::Arc};

use athena_core_control_service::crypto::CredentialCipher;
use athena_core_control_service::store::{PgCoreControlStore, StoreError};
use athena_runtime_plane_service::state::RuntimePlaneState;
use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{RepoResource, RequestedRepo};
use crate::run_api::ApplicationError;

const MAX_IDEMPOTENCY_KEY_BYTES: usize = 255;
const MAX_AGENT_PAGE_SIZE: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SessionRepoAuthoringState {
    Unknown,
    Available,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct SessionRepoAuthoring {
    pub state: SessionRepoAuthoringState,
    pub head_sha: Option<String>,
    pub dirty: Option<bool>,
    pub preparation_failure: Option<athena_core_control::Failure>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct SessionRepoResource {
    pub id: Uuid,
    pub position: u32,
    pub repo: RepoResource,
    pub branch_name: String,
    pub seed_branch_name: Option<String>,
    pub selection_version: u64,
    pub authoring: SessionRepoAuthoring,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct SessionResource {
    pub id: Uuid,
    pub title: String,
    pub repos: Vec<SessionRepoResource>,
    #[serde(flatten)]
    pub settings: athena_core_control_service::store::session_patch::SessionUserSettings,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct SessionProcessPage {
    pub processes:
        Vec<athena_core_control_service::store::session_process_sessions::ProcessSessionSummary>,
    pub next_offset: Option<i64>,
}

pub(crate) use athena_core_control::AgentApprovalMode;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentResource {
    pub activity: Option<String>,
    pub active_tools: Vec<String>,
    pub parent_agent_id: Option<Uuid>,
    pub status: String,
    pub thinking: Option<athena_core_control::inference::ThinkingChoice>,
    pub id: Uuid,
    pub session_id: Uuid,
    pub model_route_id: Uuid,
    pub approval_mode: AgentApprovalMode,
    pub effective_approval_mode: AgentApprovalMode,
    pub authority: athena_core_control::AgentAuthority,
    pub memory_namespaces: Option<Vec<String>>,
    pub created_at: DateTime<Utc>,
    pub closed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SessionOrigin {
    pub session: SessionResource,
    pub agent: AgentResource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreateSessionCommand {
    pub requested_lab_id: Option<Uuid>,
    pub title: Option<String>,
    pub repos: Vec<RequestedRepo>,
    /// Semantic `{scope, name}` reference; absence means any visible pool.
    pub authoring_pool: Option<(String, String)>,
    /// Discovery visibility is an explicit caller-owned creation choice.
    /// Internal and action callers leave this false.
    pub visible: bool,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SetSessionAuthoringPoolCommand {
    pub session_id: Uuid,
    /// Semantic `{scope, name}` reference; absence means any visible pool.
    pub authoring_pool: Option<(String, String)>,
    pub expected_version: i32,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SessionRepoReconcileMode {
    FfOnly,
    Merge,
    Rebase,
}

impl SessionRepoReconcileMode {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::FfOnly => "ff_only",
            Self::Merge => "merge",
            Self::Rebase => "rebase",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReconcileSessionRepoCommand {
    pub session_id: Uuid,
    pub attachment_id: Uuid,
    pub expected_selection_version: i32,
    pub mode: SessionRepoReconcileMode,
    pub expected_remote_head_sha: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PublishSessionRepoCommand {
    pub session_id: Uuid,
    pub attachment_id: Uuid,
    pub expected_selection_version: i32,
    pub expected_published_head_sha: Option<String>,
    pub upload_code_bundle: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AddSessionReposCommand {
    pub session_id: Uuid,
    pub repos: Vec<RequestedRepo>,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AgentModelSelector {
    pub model_key: String,
    pub connection_name: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AgentModelSelection {
    ExactRoute(Uuid),
    Selector(AgentModelSelector),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreateAgentCommand {
    pub thinking: Option<athena_core_control::inference::ThinkingChoice>,
    pub session_id: Uuid,
    /// `None` is the one canonical server-resolved default selection.
    pub model_selection: Option<AgentModelSelection>,
    pub approval_mode: Option<AgentApprovalMode>,
    pub authority: Option<athena_core_control::AgentAuthority>,
    pub memory_namespaces: Option<Vec<String>>,
    pub title: Option<String>,
    /// Whether a controller-provenance Agent is promoted into the owner's
    /// ordinary collection. Agents without controller provenance are always
    /// collection-visible.
    pub controller_visible: bool,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SetAgentModelCommand {
    pub thinking: Option<athena_core_control::inference::ThinkingChoice>,
    pub agent_id: Uuid,
    pub model_selection: Option<AgentModelSelection>,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SetAgentApprovalModeCommand {
    pub agent_id: Uuid,
    pub approval_mode: AgentApprovalMode,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RenameAgentCommand {
    pub lab_id: Uuid,
    pub session_id: Uuid,
    pub agent_id: Uuid,
    pub title: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SetAgentRoleCommand {
    pub agent_id: Uuid,
    pub authority: athena_core_control::AgentAuthority,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SetAgentMemoryNamespacesCommand {
    pub agent_id: Uuid,
    pub memory_namespaces: Option<Vec<String>>,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListAgentsCommand {
    pub include_unlisted: bool,
    pub session_id: Uuid,
    pub page_size: usize,
    pub page_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct ListAgentsPage {
    pub agents: Vec<AgentResource>,
    pub next_page_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListAgentItemsCommand {
    pub agent_id: Uuid,
    pub turn_id: Option<Uuid>,
    pub page_size: usize,
    pub page_token: String,
    pub page_anchor: AgentItemPageAnchor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AgentItemPageAnchor {
    Beginning,
    Latest,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct ListAgentItemsPage {
    pub items: Vec<AgentItem>,
    pub next_page_token: String,
    pub stream_cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub(crate) struct AgentSender {
    #[serde(skip_deserializing)]
    pub display_name: Option<String>,
    pub agent_id: Uuid,
    pub session_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct AgentUserMessage {
    pub sender: Option<AgentSender>,
    pub text: String,
    pub attachments: Vec<Value>,
    pub receipt_id: Uuid,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentAssistantMessage {
    pub text: String,
    pub stream_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct AgentToolCall {
    pub call_id: Uuid,
    pub provider_call_id: Option<String>,
    pub tool_name: String,
    pub input: Value,
    pub state: Option<String>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct AgentToolResult {
    pub call_id: Uuid,
    pub provider_call_id: Option<String>,
    pub tool_name: String,
    pub content: String,
    pub is_error: bool,
    pub output: Value,
    pub status: String,
    pub run_target_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentApprovalInteraction<T> {
    pub call_id: Uuid,
    pub call_state: String,
    #[serde(flatten)]
    pub interaction: T,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentApprovalResponse {
    pub request_id: String,
    pub approved: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentQuestionResponse {
    pub request_id: String,
    pub answers: Vec<(String, AnswerValue)>,
    pub redacted_question_ids: Vec<String>,
    pub public_text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentInputInteraction<T> {
    pub request_state: Option<String>,
    pub call_id: Option<Uuid>,
    #[serde(flatten)]
    pub interaction: T,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub(crate) enum AgentItemContent {
    UserMessage(AgentUserMessage),
    AssistantMessage(AgentAssistantMessage),
    ToolCall(AgentToolCall),
    ToolResult(AgentToolResult),
    ApprovalRequest(AgentApprovalInteraction<AgentApprovalRequest>),
    ApprovalResponse(AgentApprovalInteraction<AgentApprovalResponse>),
    InputRequest(AgentInputInteraction<AgentQuestionRequest>),
    InputResponse(AgentInputInteraction<AgentQuestionResponse>),
    SystemMessage(String),
    Interrupt(Option<String>),
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct AgentItem {
    pub id: Uuid,
    pub agent_id: Uuid,
    pub sequence: u64,
    pub turn_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub content: AgentItemContent,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentMessageReceipt {
    pub id: Uuid,
    pub agent_id: Uuid,
    pub accepted_at: DateTime<Utc>,
    pub origin: AgentSubmissionOrigin,
}

pub(crate) use athena_core_control_service::store::session_ingress::MessageSubmissionOrigin as AgentSubmissionOrigin;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SendMessageCommand {
    pub agent_id: Uuid,
    pub text: String,
    /// Transport-decoded selectors. The application validates and fingerprints
    /// the generated input union; transactional ingress projects display metadata.
    pub attachments: Vec<Value>,
    pub idempotency_key: String,
}

/// Interrupt intent decoded into the neutral Agent application boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InterruptAgentCommand {
    pub agent_id: Uuid,
    pub reason: Option<String>,
    pub idempotency_key: String,
}

/// Durable acceptance of one exact Agent interrupt command.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentInterruptReceipt {
    pub agent_id: Uuid,
    pub directive_id: Option<Uuid>,
    pub event_id: Option<Uuid>,
    pub accepted_at: DateTime<Utc>,
    pub had_active_work: bool,
    pub agent_status: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CloseAgentCommand {
    pub agent_id: Uuid,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResumeAgentCommand {
    pub agent_id: Uuid,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentLifecycleReceipt {
    pub agent_id: Uuid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AgentTurnStatus {
    Completed,
    Failed,
    Interrupted,
    WaitingForApproval,
    WaitingForInput,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum AgentApprovalRequestKind {
    Command,
    FileChange,
    Tool,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct AgentApprovalFileChange {
    pub path: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct AgentApprovalRequest {
    pub request_id: String,
    pub kind: AgentApprovalRequestKind,
    pub summary: String,
    pub reason: Option<String>,
    pub tool_name: Option<String>,
    pub parameters: Option<Value>,
    pub command: Vec<String>,
    pub cwd: Option<String>,
    pub file_changes: Vec<AgentApprovalFileChange>,
    pub ordinal: u32,
    pub total: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentQuestionOption {
    pub label: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentQuestion {
    pub question_id: String,
    pub question: String,
    pub header: String,
    pub options: Vec<AgentQuestionOption>,
    pub multi_select: bool,
    pub allow_other: bool,
    pub secret: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentQuestionRequest {
    pub request_id: String,
    pub questions: Vec<AgentQuestion>,
    pub ordinal: u32,
    pub total: u32,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub(crate) enum TurnPendingRequest {
    Approval(AgentApprovalRequest),
    Question(AgentQuestionRequest),
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) struct AgentTurn {
    pub receipt_id: Uuid,
    pub agent_id: Uuid,
    pub turn_id: Option<Uuid>,
    pub status: AgentTurnStatus,
    pub final_text: Option<String>,
    pub pending_request: Option<TurnPendingRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(untagged)]
pub(crate) enum AnswerValue {
    Single(String),
    Multiple(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AgentRequestResponse {
    Approve,
    Reject,
    Answers(BTreeMap<String, AnswerValue>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RespondToAgentRequestCommand {
    pub agent_id: Uuid,
    pub request_id: String,
    pub response: AgentRequestResponse,
    pub idempotency_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct AgentRequestResponseReceipt {
    pub id: Uuid,
    pub agent_id: Uuid,
    pub request_id: String,
    pub accepted_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct SessionApplication {
    pub(super) store: PgCoreControlStore,
    pub(super) runtime: RuntimePlaneState,
    pub(super) gateway: crate::runtime::RuntimeWorkerGateway,
    pub(super) credential_cipher: Option<Arc<CredentialCipher>>,
    pub(super) inference: Arc<crate::config::InferenceConfig>,
    pub(super) response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
    pub(super) page_token_secret: String,
    pub(super) interactive_connection_capacity: u32,
}

impl SessionApplication {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: PgCoreControlStore,
        runtime: RuntimePlaneState,
        gateway: crate::runtime::RuntimeWorkerGateway,
        credential_cipher: Option<Arc<CredentialCipher>>,
        inference: Arc<crate::config::InferenceConfig>,
        response_waiters: crate::endpoint_transport::EndpointResponseWaiters,
        page_token_secret: String,
        interactive_connection_capacity: u32,
    ) -> Self {
        Self {
            store,
            runtime,
            gateway,
            credential_cipher,
            inference,
            response_waiters,
            page_token_secret,
            interactive_connection_capacity,
        }
    }
}

pub(crate) fn validate_idempotency_key(key: &str) -> Result<(), ApplicationError> {
    if key.is_empty() || key.len() > MAX_IDEMPOTENCY_KEY_BYTES || key.as_bytes().contains(&0) {
        return Err(ApplicationError::known_invalid(
            "invalid_idempotency_key",
            "idempotency_key",
            "idempotency_key must be non-empty, NUL-free, and at most 255 bytes",
        ));
    }
    Ok(())
}

pub(super) fn normalized_page_size(requested: usize) -> Result<usize, ApplicationError> {
    if requested > MAX_AGENT_PAGE_SIZE {
        return Err(ApplicationError::known_invalid(
            "page_size_out_of_range",
            "page.page_size",
            format!("page_size must be between 1 and {MAX_AGENT_PAGE_SIZE}"),
        ));
    }
    Ok(if requested == 0 { 50 } else { requested })
}

pub(crate) fn canonical_digest(value: Value) -> Result<String, ApplicationError> {
    let bytes = athena_core_control::canonical_json_bytes(&value).map_err(|error| {
        ApplicationError::known_internal(format!("request digest failed: {error}"))
    })?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(super) fn store_error(error: sqlx::Error) -> ApplicationError {
    application_store_error(StoreError::from(error))
}

pub(super) fn application_store_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::Conflict(message)
            if message
                == athena_core_control_service::store::session_idempotency::IDEMPOTENCY_CONFLICT =>
        {
            ApplicationError::known_conflict("idempotency_conflict", message)
        }
        other => ApplicationError::known_from_store_error(other),
    }
}

pub(super) fn session_mutation_error(error: StoreError) -> ApplicationError {
    match error {
        StoreError::Conflict(message)
            if message
                == athena_core_control_service::store::session_idempotency::IDEMPOTENCY_CONFLICT =>
        {
            ApplicationError::known_conflict("idempotency_conflict", message)
        }
        other => ApplicationError::from_dispatched_store_mutation(other),
    }
}

pub(super) fn unresolved_session_mutation_error(error: ApplicationError) -> ApplicationError {
    error.with_certainty(athena_core_control::FailureCertainty::Unknown)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idempotency_key_is_exact_and_bounded() {
        assert!(validate_idempotency_key("block:turn:1").is_ok());
        assert!(validate_idempotency_key(" key ").is_ok());
        assert!(validate_idempotency_key("   ").is_ok());
        assert!(validate_idempotency_key(&"x".repeat(255)).is_ok());
        assert!(validate_idempotency_key("").is_err());
        assert!(validate_idempotency_key("key\0suffix").is_err());
        assert!(validate_idempotency_key(&"é".repeat(128)).is_err());
        assert!(validate_idempotency_key(&"x".repeat(256)).is_err());
    }

    #[test]
    fn canonical_digest_retains_persisted_request_identity() {
        let request = serde_json::json!({"b": 1, "a": [null, true, {"z": 2, "x": "é"}]});
        assert_eq!(
            canonical_digest(request).unwrap(),
            "83aa8df3bbc5789cd99f3d1da579e3eac37c2aa9566748c4bcd92e6f27517fe6"
        );
    }

    #[test]
    fn canonical_digest_ignores_object_insertion_order() {
        let left = serde_json::json!({"b": 2, "a": {"d": 4, "c": 3}});
        let right = serde_json::json!({"a": {"c": 3, "d": 4}, "b": 2});
        assert_eq!(
            canonical_digest(left).unwrap(),
            canonical_digest(right).unwrap()
        );
    }
}
