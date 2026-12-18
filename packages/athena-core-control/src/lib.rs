//! Durable engine semantics for Athena's Rust core-control migration.
//!
//! This crate is intentionally database-free. It defines the state machines and
//! wire-adjacent value types that the DB-backed Rust control plane will use as
//! the single owner of durable run, attempt, gate, and wake semantics.

pub mod agent_tree;
pub mod attempts;
pub mod authoring_placement;
pub mod authorization;
pub mod canonical_json;
pub mod compute_endpoint;
pub mod compute_identity;
pub mod config_overrides;
pub mod content_hash;
pub mod cross_repo;
pub mod discovery_model;
pub mod email;
pub mod expansion_ancestry;
pub mod failure;
pub mod gate_evaluation;
pub mod gate_predicate;
pub mod gates;
pub mod grpc_caller_policy;
pub mod image_specs;
pub mod inference;
pub mod inference_admission;
pub mod inspector_bundle;
pub mod json_schema;
pub mod kubernetes;
pub mod lab_access;
pub mod launch_gates;
pub mod launch_policy;
pub mod lifecycle;
pub mod logical_value;
pub mod model_context_policy;
pub mod node_target;
pub mod notes;
pub mod outputs;
pub mod public_endpoint;
pub mod references;
pub mod repo_identity;
mod resolution_schema;
pub mod resources;
pub mod run_events;
pub mod run_launch_source;
pub mod runtime_attempt_graph;
pub mod runtime_calls;
pub mod runtime_input;
pub mod session_directives;
pub mod session_question;
pub mod session_title;
pub mod session_tool_catalog;
pub mod tool_permission;
pub use compute_endpoint::{ComputeEndpointStatus, InvalidComputeEndpointStatus};
pub use tool_permission::{AgentApprovalMode, InvalidAgentApprovalMode};
pub mod turn_call_planning;
pub mod turn_frontier;
pub mod turn_phase_machine;
pub mod wake;
pub mod wire_projection;
pub mod workflow_compile_native;
mod workflow_dependencies;
pub mod workflow_fragments_native;
pub mod workflow_graph_native;
mod workflow_identifiers;
pub mod workflow_model;

pub use authorization::{
    AuthorizationDecision, AuthorizationEffect, AuthorizationReason, BuiltInRolePolicy,
    EffectiveTeamRole, InternalServicePrincipal, InvalidActionId, InvalidAuthorizationRequest,
    InvalidTeamRole, LabAction, PolicyEvaluationError, PrincipalRef, RoleGrant, RoleId,
    RolePolicyEvaluator, RolePolicyRequest, ScopeAction, ScopeKind, ScopeResourceRef, TeamAction,
    TeamRole, TeamRoleRef, BUILTIN_ROLE_POLICY_REVISION,
};
pub use canonical_json::{canonical_json_bytes, canonical_json_string, canonical_json_value};
pub use email::normalize_email_address;
pub use expansion_ancestry::{
    append_block_expansion_ancestry, append_expansion_identity, materialized_expansion_ancestry,
    root_expansion_ancestry, validate_materialized_attempt_ancestry, ExpansionIdentity,
    ExpansionIdentityKind,
};
pub use failure::{Failure, FailureCertainty, FailureKind};
pub use json_schema::{validate_json_schema, JsonSchemaValidationError};
pub use lab_access::{
    can_assign_agent_role, can_assign_lab_role, can_grant_lab_role_actions, AgentAuthority,
    ApiCredentialKind, EffectiveLabRole, InvalidApiCredentialKind, InvalidLabRole, LabRole,
    LabRoleRef,
};
pub use repo_identity::{
    normalize_repo_identity, posix_normpath, REPOSITORY_IDENTITY_MISMATCH_ERROR_CODE,
    REPOSITORY_PUSH_IDENTITY_MISMATCH_ERROR_CODE,
};
pub use resources::{
    match_attempt_resources, resource_request_from_authored, resource_request_from_environment,
    validate_authored_resource_request, ResourceAllocation, ResourceMatchDecision, ResourceRequest,
    RunnerCapabilities,
};
pub use run_launch_source::{
    AttachmentSourceRevision, PublishedRefSelector, RunAttachmentSelectionFence, RunLaunchSource,
    RunLaunchSourceError,
};
pub use runtime_calls::*;
pub use session_directives::{
    pending_session_directive_is_admissible, session_active_runtime_projection_policy,
    SessionActiveRuntimeProjectionPolicy, SESSION_INTERRUPT_DIRECTIVE_KIND,
    SESSION_MANUAL_DIRECTIVE_KINDS, SESSION_RESPONSE_DIRECTIVE_KINDS,
    SESSION_SYSTEM_EVENT_DIRECTIVE_KIND,
};
pub use session_question::{
    public_session_question_response_payload, validate_and_project_session_question_response,
    validate_stored_session_question, CanonicalSessionQuestionResponse, SessionQuestionAnswerValue,
    SessionQuestionAnswers, SessionQuestionResponseError, StoredSessionQuestionItem,
    StoredSessionQuestionOption, StoredSessionQuestionPayload, REDACTED_SESSION_ANSWER,
};
pub use session_title::{
    default_session_title, normalize_session_title, SessionTitleError, MAX_SESSION_TITLE_CHARS,
};
pub use session_tool_catalog::{
    activated_session_tool_records, estimated_session_context_tokens, lab_mcp_tools_for_actions,
    search_deferred_session_tools, session_context_bytes_per_estimated_token,
    session_context_static_bytes, session_tool_catalog_hash, session_tool_catalog_names,
    session_tool_catalog_records, session_tool_record, stable_session_tool_records,
    tool_accepts_explicit_lab_id, tool_call_required_lab_action, tool_catalog_records,
    tool_discovery_lab_action, tool_supports_lab_credential, validate_and_classify_session_tool,
    validate_and_classify_tool, validate_session_tool_output, validate_tool_inspection_document,
    visible_session_tool_revisions, ExternalToolScope, SessionToolInputError,
    SessionToolOutputError, SessionToolRecord, SessionToolSearchMatch, ToolConcurrency,
    ToolDispatchTarget, ToolExecutorSurface, ToolExposure, ToolInvocationMeta, ToolMutationTier,
    ToolSurface, SESSION_SKILL_CATALOG_JSON,
};
pub use turn_call_planning::{
    resolve_tool_attachment_route, SessionAttachmentRoute, ToolActorRoute, ToolRoutingFacts,
};

pub use attempts::{
    active_attempt_restore_decision, attempt_allows_successful_run_completion,
    attempt_claim_release_action_for_status, attempt_dependencies_decision,
    attempt_dependency_failure_propagates, attempt_lease_renewal_accepted_statuses,
    attempt_retry_decision, attempt_runtime_state_update_accepted_statuses, attempt_status_wire,
    claim_attempt_dispatch_transition, classify_materialized_run_attempt_tick,
    classify_run_attempt_tick, compute_effective_cache_key,
    compute_endpoint_action_attempt_match_accepted_statuses, dependency_failed_message,
    expander_child_closeout_decision, expander_dependency_closeout_decision,
    finalize_confirmed_attempt_cancellation, finalize_unconfirmed_attempt_cancellation,
    leaf_dependency_closeout_decision, map_partial_success_closeout_decision,
    materialized_attempt_role_decision, materialized_branch_fragment_spec,
    materialized_dependency_node_ids, materialized_dependency_output_references,
    materialized_effective_cache_key, materialized_executable_spec,
    materialized_expander_child_closeout_decision,
    materialized_expander_dependency_closeout_decision, materialized_leaf_declared_output_names,
    materialized_loop_fragment_spec, materialized_map_fragment_spec,
    materialized_nodes_pruned_by_seeds, materialized_required_output_names,
    materialized_run_attempt_tick_inputs, normalize_attempt_resolution, parse_attempt_status,
    parse_compute_endpoint_action_attempt_match_kind, parse_run_attempt_tick_node_kind,
    parse_runtime_callback_kind, plan_node_resolution, transition_attempt_status,
    workflow_ir_stats, ActiveAttemptRestoreDecision, AttemptClaimReleaseAction,
    AttemptClaimReleaseError, AttemptDependencyDecision, AttemptDispatchClaimError,
    AttemptExpansionState, AttemptExpansionStateError, AttemptMapExpansionItem,
    AttemptRetryDecision, AttemptStatus, AttemptTransition, AttemptTransitionError,
    AttemptTransitionOutput, BackendHandle, BlockCompletion, BlockCompletionError,
    ComputeEndpointActionAttemptMatchKind, DependencyAttemptState,
    EffectiveCacheDependencyAttemptState, EffectiveCacheDependencyOutputState,
    ExpanderChildAttemptState, ExpanderChildCloseoutAction, ExpanderChildCloseoutDecision,
    ExpanderDependencyCloseoutAction, ExpanderDependencyCloseoutDecision,
    LeafDependencyCloseoutAction, LeafDependencyCloseoutDecision, MaterializedAttemptRole,
    MaterializedAttemptRoleAction, MaterializedAttemptRoleDecision, MaterializedExecutableSpec,
    MaterializedExpanderChildAttemptState, MaterializedInlineFragmentSpec,
    MaterializedLoopFragmentSpec, MaterializedMapFragmentSpec, MaterializedOutputReference,
    MaterializedRequiredOutputAttemptState, NodeResolutionPlan, ResolutionAction, ResolutionFacts,
    ResolutionPolicy, ResolutionReason, RunAttemptTickAction, RunAttemptTickNodeKind,
    RuntimeCallbackKind, CACHED_RESOLUTION, DEP_FAILED_RESOLUTION, EXECUTED_RESOLUTION,
    SEEDED_RESOLUTION, SKIPPED_RESOLUTION,
};
pub use config_overrides::{ConfigOverride, ConfigOverrides};
pub use gate_evaluation::{
    event_can_evaluate_gates, gates_to_fire_for_event, GateEvaluationCandidate,
    GateEvaluationError, GateEvaluationEvent,
};
pub use gate_predicate::{
    gate_predicate_display, gate_predicate_has_gate_refs, gate_predicate_kind,
    gate_predicate_requires_metric_history, gate_predicate_summary, AttemptStatusPredicate,
    ComparisonOperator, CompoundOperator, GatePredicate, GatePredicateDisplayNode,
    GatePredicateDisplayReference, MetricReducer, RunStatusPredicate,
};
pub use gates::{
    canonicalize_gate_actions, consume_gate_budget, gate_action_result_wire, gate_budget_is_active,
    normalize_gate_action, normalize_gate_actions, normalize_gate_budget,
    normalize_gate_release_source, normalize_gate_source, validate_input_schema_definition,
    validate_payload_against_input_schema, GateActionDefinition, GateActionKind, GateInputError,
    HoldGateActionParams, KillGateActionParams, RunGateActionParams, WakeAgentMode,
    WakeGateActionParams, WakeModelSelector, WebhookGateActionParams, GATE_ACTION_HOLD,
    GATE_ACTION_KILL, GATE_ACTION_PAUSE, GATE_ACTION_RESUME, GATE_ACTION_START, GATE_ACTION_WAKE,
    GATE_ACTION_WEBHOOK, GATE_RELEASE_SOURCE_AGENT, GATE_RELEASE_SOURCE_UI, GATE_SOURCE_PROFILE,
    GATE_SOURCE_RUNTIME,
};
pub use launch_gates::{normalize_launch_gates, LaunchGateError};
pub use launch_policy::{validate_policy_overlay, LaunchPolicyError};
pub use lifecycle::{
    active_run_quota_statuses, classify_run_loop, display_status_wire, display_tone_wire,
    finalize_confirmed_run_cancellation, finalize_preparing_run_transition,
    finalize_unconfirmed_run_cancellation, parse_run_status, project_run_lifecycle,
    project_run_status, run_status_transition_summary, run_status_wire, transition_run_status,
    RunCapabilities, RunDisplayTone, RunLifecycleProjection, RunLifecycleTransition, RunLoopAction,
    RunStatus, RunStatusError, RunStatusProjection, StepDisplayStatus, ACTIVE_RUN_QUOTA_STATUSES,
};
pub use outputs::{
    compute_explicit_seeded_effective_cache_key, execution_output_cache_reuse_decision,
    normalize_execution_output_resolution_origin, ExecutionOutputCacheReuseDecision,
    ExecutionOutputError, RESOLUTION_ORIGIN_CACHED, RESOLUTION_ORIGIN_EXECUTED,
    RESOLUTION_ORIGIN_SEEDED,
};
pub use wake::engine_wake_directive_summary;
pub use wire_projection::{
    event_display_projection, gate_action_label, tool_dispatch_kind, tool_result_projection,
    workspace_status_label, EventDisplayProjection, ToolResultProjection,
    ToolResultProjectionInputs,
};
