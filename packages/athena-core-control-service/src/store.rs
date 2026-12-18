use athena_core_control::discovery_model::ExecutionBackend;
use athena_core_control::workflow_model::executable::{ExecutableNode, ExecutableWorkflow};
use athena_core_control::{
    active_attempt_restore_decision, active_run_quota_statuses,
    attempt_claim_release_action_for_status, attempt_dependencies_decision, attempt_retry_decision,
    attempt_status_wire, display_status_wire, display_tone_wire, engine_wake_directive_summary,
    event_can_evaluate_gates, finalize_confirmed_attempt_cancellation,
    finalize_confirmed_run_cancellation, finalize_preparing_run_transition,
    finalize_unconfirmed_attempt_cancellation, finalize_unconfirmed_run_cancellation,
    gate_action_result_wire, gate_predicate_requires_metric_history, gates_to_fire_for_event,
    materialized_dependency_node_ids, materialized_leaf_declared_output_names,
    normalize_gate_budget, parse_attempt_status, parse_run_status, project_run_status,
    run_status_transition_summary, run_status_wire, runtime_call_cancel_decision,
    runtime_call_consume_decision, runtime_call_parent_completion_decision,
    runtime_call_replay_decision, transition_attempt_status, transition_run_status,
    transition_runtime_call_state, validate_runtime_call_key, validate_runtime_call_request_hash,
    ActiveAttemptRestoreDecision, AttemptExpansionState, AttemptRetryDecision, AttemptStatus,
    BlockCompletion, DependencyAttemptState, ExecutionOutputError, ExpanderChildCloseoutDecision,
    ExpanderDependencyCloseoutDecision, Failure, FailureKind, GateActionDefinition, GateActionKind,
    GateEvaluationCandidate, GateEvaluationEvent, GatePredicate, LeafDependencyCloseoutDecision,
    MaterializedAttemptRole, MaterializedAttemptRoleDecision, ResourceAllocation,
    RunAttachmentSelectionFence, RunCapabilities, RunLaunchSource, RunStatus,
    RuntimeCallCancelDecision, RuntimeCallConsumeDecision, RuntimeCallParentCompletionDecision,
    RuntimeCallParentCompletionFact, RuntimeCallReplayDecision, RuntimeCallState,
    RuntimeCallbackKind, WakeAgentMode,
};
use athena_json_contracts::run_recovery::ExecutionRetryCategory;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Postgres, Transaction};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use uuid::Uuid;

pub mod action_fence;
pub mod action_tasks;
pub mod admin_mutations;
pub mod artifact_lineage;
pub mod artifacts_write;
mod attempt_callbacks;
mod attempt_creation;
mod attempt_deadlines;
mod attempt_dispatch;
mod attempt_dispatch_commands;
mod attempt_expander_closeout;
mod attempt_materialized_roles;
mod attempt_output_contract;
pub mod attempt_recovery;
mod attempt_state_commands;
mod attempt_support;
mod attempt_transitions;
mod attempts;
pub mod authoring_context;
pub mod authoring_context_retirement;
pub mod authorization;
pub mod code_bundles;
mod compute_endpoint_lifecycle;
pub mod compute_endpoints;
pub mod compute_identities;
pub mod compute_pools;
mod core_store_impl;
mod core_store_output_impl;
mod core_store_run_impl;
pub mod credentials;
pub mod discovery_projection;
mod event_support;
mod events;
pub mod execution_inputs;
pub mod execution_output_preparations;
mod execution_output_reuse;
mod execution_outputs;
mod gate_support;
mod gate_types;
mod gate_wakes;
mod gates;
mod idempotency;
pub mod image_builds;
pub mod inference_admission;
pub mod inspector_bundles;
pub mod inspector_projection;
pub mod kubernetes_dispatches;
pub mod lab_access;
pub mod labs;
pub mod maintenance_cleanup;
mod map_items;
mod node_targets;
pub mod notes;
pub mod overlay_inspectors;
mod public_run_launch;
pub mod rbac;
pub mod read_snapshot;
pub mod references;
pub mod repo_surfaces;
mod retained_run_values;
mod run_api_projections;
mod run_api_types;
mod run_deletion;
pub use authorization::ApiCallerPrincipal;
pub use run_deletion::RunDeletionSelector;
pub mod run_context;
mod run_inspection;
mod run_kill;
mod run_lifecycle;
mod run_locking;
pub mod run_mutations;
mod run_notifications;
pub mod run_preparation;
pub mod run_profiles;
mod run_projections;
mod run_scheduler;
mod run_summaries;
use run_scheduler::RunMutationAuthority;
pub use run_scheduler::{RunSchedulerClaim, RunSchedulerStore};
mod agent_completion;
pub mod agent_tree;
pub mod message_attachments;
pub mod run_visibility;
pub mod runtime_call_input_uploads;
mod runtime_call_pins;
mod runtime_calls;
mod session_agent_append;
pub mod session_agent_config;
pub mod session_agent_items;
pub mod session_api_authority;
pub mod session_archive_plan;
pub mod session_attachment_mutations;
pub mod session_attachments;
pub mod session_authoring_placement;
pub mod session_collection;
pub mod session_context_updates;
mod session_controller;
pub mod session_directives;
mod session_graph_cleanup;
pub mod session_idempotency;
pub mod session_ingress;
pub mod session_initialization;
pub mod session_lifecycle;
pub mod session_live;
pub mod session_patch;
pub mod session_permissions;
pub mod session_process_sessions;
pub mod session_receipts;
pub mod session_runtime_claims;
pub mod session_stream;
mod session_turn_context;
mod session_turn_diagnostics;
pub mod session_turns;
mod session_wake_seed;
pub mod session_work;
pub mod storage_usage;
pub mod teams;
mod type_impls;
mod types;
pub mod upload_status;

pub(crate) use attempt_support::*;
pub use compute_endpoint_lifecycle::{
    ComputeEndpointConnectionTeardown, ComputeEndpointGenerationDisconnect,
    ComputeEndpointLifecycleOutcome,
};
pub(crate) use event_support::*;
pub(crate) use gate_support::*;
pub use gate_types::*;
pub(crate) use gate_wakes::*;
pub(crate) use idempotency::*;
pub use run_api_types::*;
pub(crate) use run_kill::*;
pub(crate) use run_lifecycle::*;
pub use run_notifications::{
    load_run_live_status_projection, RunLiveNotification, RunLiveStatusProjection,
};
pub use session_controller::{RunWakeTranscriptSeed, SessionControllerProvenance};
pub(crate) use session_wake_seed::*;
pub use types::*;
pub use upload_status::{InvalidUploadStatus, UploadStatus};

/// Storage availability shared by policy evaluation and reconnectable
/// transports. Connection loss can leave the outcome unknown; this fact
/// does not authorize replay of a transaction or an enclosing operation.
pub fn is_transient_infrastructure_error(error: &StoreError) -> bool {
    if error.is_retryable_transaction_failure() {
        return true;
    }
    let StoreError::Database(error) = error else {
        return false;
    };
    match error {
        sqlx::Error::Database(database) => database.code().is_some_and(|code| {
            matches!(
                code.as_ref(),
                // PostgreSQL closes a suspended scheduler's connection at its
                // idle-transaction deadline. Retry from durable state; this is
                // an ownership/availability interruption, not a Run failure.
                "25P03"
                    | "57P01"
                    | "57P02"
                    | "57P03"
                    | "08000"
                    | "08001"
                    | "08003"
                    | "08004"
                    | "08006"
                    | "08007"
                    | "08P01"
            )
        }),
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::PoolTimedOut
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => true,
        _ => false,
    }
}

/// Capped exponential delay with stable per-scope jitter.
///
/// The durable retry counter selects the exponential window. Mixing the
/// command scope into the upper half of that window prevents many failed Runs
/// from retrying in lockstep without introducing another coordination owner.
pub fn transient_retry_delay(
    base: std::time::Duration,
    maximum: std::time::Duration,
    consecutive_errors: u32,
    scope_id: Uuid,
) -> std::time::Duration {
    let exponent = consecutive_errors.saturating_sub(1).min(30);
    let ceiling = base.saturating_mul(1_u32 << exponent).min(maximum);
    let floor = ceiling / 2;
    let jitter_window_nanos = ceiling
        .saturating_sub(floor)
        .as_nanos()
        .min(u128::from(u64::MAX));
    if jitter_window_nanos == 0 {
        return ceiling;
    }

    let mut entropy = scope_id.as_u128() ^ u128::from(consecutive_errors);
    entropy ^= entropy >> 33;
    entropy = entropy.wrapping_mul(0xff51afd7ed558ccdff51afd7ed558ccdu128);
    entropy ^= entropy >> 33;
    let jitter_nanos = u64::try_from(entropy % (jitter_window_nanos + 1))
        .expect("jitter window is bounded to u64 nanoseconds");
    floor.saturating_add(std::time::Duration::from_nanos(jitter_nanos))
}

pub async fn load_run_input_outputs(
    pool: &PgPool,
    lab_id: Uuid,
    execution_output_ids: &[Uuid],
) -> Result<Vec<RunInputOutputProjectionRow>, StoreError> {
    execution_outputs::load_run_input_outputs(pool, lab_id, execution_output_ids).await
}

/// Canonical serialization and bounded identity for a normalized node-ID vector.
///
/// Callers own trimming, sorting, and de-duplication before using this value as
/// a durable command identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalNormalizedNodeIds {
    pub json: String,
    pub digest: String,
}

pub fn canonical_normalized_node_ids(
    node_ids: &[String],
) -> Result<CanonicalNormalizedNodeIds, serde_json::Error> {
    use sha2::{Digest, Sha256};

    let json = serde_json::to_string(node_ids)?;
    let digest = format!("{:x}", Sha256::digest(json.as_bytes()));
    Ok(CanonicalNormalizedNodeIds { json, digest })
}

#[derive(Debug, Clone)]
pub struct PgCoreControlStore {
    pool: PgPool,
    run_mutation_authority: RunMutationAuthority,
    authorization: authorization::AuthorizationService,
}

impl PgCoreControlStore {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            run_mutation_authority: RunMutationAuthority::Command,
            authorization: authorization::AuthorizationService::default(),
        }
    }

    pub fn with_authorization(
        pool: PgPool,
        authorization: authorization::AuthorizationService,
    ) -> Self {
        Self {
            pool,
            run_mutation_authority: RunMutationAuthority::Command,
            authorization,
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub fn authorization(&self) -> &authorization::AuthorizationService {
        &self.authorization
    }

    pub fn with_team_access(
        mut self,
        policy: std::sync::Arc<dyn authorization::TeamAccessPolicy>,
    ) -> Self {
        self.authorization = self.authorization.with_team_access(policy);
        self
    }
}

/// Stable semantic conflicts projected by the durable store.
///
/// `StoreError::Conflict` remains the general error shape used throughout the
/// control plane. Callers that need protocol-stable behavior must branch on
/// this typed projection rather than interpreting arbitrary conflict prose.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreConflictKind {
    /// This process generation is disconnected and needs transport adoption
    /// before heartbeat writes can resume.
    EndpointSessionDisconnected,
    EndpointSessionSuperseded,
    IdempotencyConflict,
    RunLaunchDeleted,
    RunPreparationLeaseLost,
    RunPolicyEvaluationPending,
    RunNotRunning,
    NodeHeld,
    ChildRunAncestryInvalid,
    AgentClosed,
    MemoryAccessDisabled,
    AttachmentMutationBusy,
    AttachmentSelectionChanged,
}

impl StoreConflictKind {
    pub const fn code(self) -> &'static str {
        match self {
            Self::EndpointSessionDisconnected => "endpoint_session_disconnected",
            Self::EndpointSessionSuperseded => "endpoint_session_superseded",
            Self::IdempotencyConflict => "idempotency_conflict",
            Self::RunLaunchDeleted => "run_launch_deleted",
            Self::RunPreparationLeaseLost => "run_preparation_lease_lost",
            Self::RunPolicyEvaluationPending => "run_policy_evaluation_pending",
            Self::RunNotRunning => "run_not_running",
            Self::NodeHeld => "node_held",
            Self::ChildRunAncestryInvalid => "child_run_ancestry_invalid",
            Self::AgentClosed => "AGENT_CLOSED",
            Self::MemoryAccessDisabled => "memory_access_disabled",
            Self::AttachmentMutationBusy => "ATTACHMENT_MUTATION_BUSY",
            Self::AttachmentSelectionChanged => "ATTACHMENT_SELECTION_CHANGED",
        }
    }

    fn from_code(code: &str) -> Option<Self> {
        match code {
            "endpoint_session_disconnected" => Some(Self::EndpointSessionDisconnected),
            "endpoint_session_superseded" => Some(Self::EndpointSessionSuperseded),
            "idempotency_conflict" => Some(Self::IdempotencyConflict),
            "run_launch_deleted" => Some(Self::RunLaunchDeleted),
            "run_preparation_lease_lost" => Some(Self::RunPreparationLeaseLost),
            "run_policy_evaluation_pending" => Some(Self::RunPolicyEvaluationPending),
            "run_not_running" => Some(Self::RunNotRunning),
            "node_held" => Some(Self::NodeHeld),
            "child_run_ancestry_invalid" => Some(Self::ChildRunAncestryInvalid),
            "AGENT_CLOSED" => Some(Self::AgentClosed),
            "memory_access_disabled" => Some(Self::MemoryAccessDisabled),
            "ATTACHMENT_MUTATION_BUSY" => Some(Self::AttachmentMutationBusy),
            "ATTACHMENT_SELECTION_CHANGED" => Some(Self::AttachmentSelectionChanged),
            _ => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// Stored ciphertext could not be decrypted. Never carry secret material
    /// or backend diagnostics across the store boundary.
    #[error("stored credential could not be decrypted")]
    CredentialDecryption,
    #[error("{entity} {id} was not found")]
    NotFound { entity: &'static str, id: Uuid },
    #[error("{0}")]
    Validation(String),
    #[error("{0}")]
    Conflict(String),
    #[error("run scheduler lease lost")]
    RunSchedulerLeaseLost,
    #[error("transcript runtime claim lost")]
    TranscriptRuntimeClaimLost,
    #[error("transcript model changed after credential resolution")]
    TurnModelSnapshotChanged,
    /// A durable Stop committed after a worker began work but before this
    /// checkpoint could be written. This is a normal session lifecycle fence,
    /// not an operational failure: the interrupt directive owns the terminal
    /// transition for the in-flight graph.
    #[error("session interrupt is pending")]
    InterruptPending,
    #[error("{0}")]
    Forbidden(String),
    #[error("{resource} limit exceeded for {scope} ({limit})")]
    LimitExceeded {
        resource: &'static str,
        scope: &'static str,
        limit: i64,
    },
    #[error("{0}")]
    Internal(String),
    #[error(transparent)]
    Database(#[from] sqlx::Error),
}

impl StoreError {
    pub fn coded_conflict(kind: StoreConflictKind) -> Self {
        Self::Conflict(kind.code().to_string())
    }

    pub fn conflict_kind(&self) -> Option<StoreConflictKind> {
        match self {
            Self::Conflict(code) => StoreConflictKind::from_code(code),
            _ => None,
        }
    }

    /// PostgreSQL aborted the transaction because of contention or a bounded
    /// statement/lock wait. Callers may retry only by restarting
    /// their whole transaction from its public ownership boundary.
    pub fn is_retryable_transaction_failure(&self) -> bool {
        matches!(
            self,
            Self::Database(sqlx::Error::Database(database))
                if database
                    .code()
                    .is_some_and(|code| retryable_transaction_sqlstate(code.as_ref()))
        )
    }
}

/// Build PostgreSQL pool options that verify every reused connection is
/// reachable and outside any open or aborted transaction before checkout.
///
/// SQLx 0.8.6 updates client-side transaction depth after awaiting the server
/// response; cancelling a transaction operation in flight can return a
/// connection with an open PostgreSQL transaction while SQLx believes it is
/// idle. Replacing the default `ping()` check with an explicit idle-transaction
/// check discards poisoned connections in one round-trip.
pub fn pg_pool_options() -> sqlx::postgres::PgPoolOptions {
    sqlx::postgres::PgPoolOptions::new()
        .test_before_acquire(false)
        .before_acquire(|conn, _meta| {
            Box::pin(async move {
                // `ROLLBACK` inside a top-level `DO` block succeeds with zero
                // warnings and without invalidating prepared statements when
                // the connection is idle, and deterministically fails with
                // `2D000` (invalid transaction termination) or `25P02`
                // (aborted transaction) if a PostgreSQL transaction is open.
                match sqlx::query!("DO $$ BEGIN ROLLBACK; END $$")
                    .execute(&mut *conn)
                    .await
                {
                    Ok(_) => Ok(true),
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            "discarding unhealthy pooled PostgreSQL connection before acquire"
                        );
                        Ok(false)
                    }
                }
            })
        })
}

/// Enrollment and storage maintenance share the serving pool with running
/// work. Bound PostgreSQL waits so abandoning an HTTP request or cleanup
/// future cannot leave a server-side query holding that pool indefinitely.
/// Recovery retries the owning operation after rollback, never a statement.
pub(crate) async fn begin_bounded_tx(
    pool: &PgPool,
) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, StoreError> {
    let mut tx = pool.begin().await?;
    sqlx::query!("SET LOCAL lock_timeout = '2s'")
        .execute(&mut *tx)
        .await?;
    sqlx::query!("SET LOCAL statement_timeout = '10s'")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

fn retryable_transaction_sqlstate(code: &str) -> bool {
    matches!(code, "40001" | "40P01" | "55P03" | "57014")
}

impl From<ExecutionOutputError> for StoreError {
    fn from(error: ExecutionOutputError) -> Self {
        Self::Conflict(error.to_string())
    }
}

#[cfg(test)]
mod tests;
