use super::*;

#[derive(Debug, Clone, serde::Serialize)]
pub struct ReviewDecision<T> {
    pub expected: T,
    pub input: Option<serde_json::Value>,
}

/// Persistence projection for hydrating a public workflow-root output into a
/// new Run input. The application layer converts this row into canonical
/// logical and executor values; callers never supply storage metadata.
#[derive(Debug, Clone, PartialEq)]
pub struct RunInputOutputProjectionRow {
    pub execution_output_id: Uuid,
    pub value: athena_core_control::logical_value::LogicalValue,
}

/// Compact server-owned Run state used by the public Run API.
///
/// `resource_version` is monotonic for one Run and currently derives from the
/// durable event ledger. The public transport may coalesce state updates but
/// must never manufacture lifecycle facts from events.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunApiSnapshotRow {
    pub run_id: Uuid,
    pub lab_id: Uuid,
    pub workflow_key: String,
    pub launch_source: RunLaunchSource,
    pub resource_version: u64,
    pub status: RunStatus,
    pub is_terminal: bool,
    pub failure: Option<Failure>,
    pub held_node_ids: Vec<String>,
    #[serde(default)]
    pub held_review_ids: BTreeMap<String, String>,
    #[serde(default)]
    pub held_input_schemas_json: BTreeMap<String, String>,
    pub pause_review_id: Option<Uuid>,
    #[serde(default)]
    pub pause_input_schema: Option<serde_json::Value>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub capabilities: RunCapabilities,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunApiNamedOutputRow {
    pub name: String,
    pub execution_output_id: Uuid,
    pub execution_attempt_id: Option<Uuid>,
    pub node_id: String,
    pub resolution_origin: String,
    pub source_execution_output_id: Option<Uuid>,
    pub value: athena_core_control::logical_value::LogicalValue,
}

/// Selection is resolved against the immutable declared workflow interface.
#[derive(Debug, Clone)]
pub enum RunOutputSelection {
    Name(String),
    Page { offset: usize, limit: usize },
}

#[derive(Debug, Clone, PartialEq)]
pub enum RunApiOutputPageRow {
    Outputs {
        run_id: Uuid,
        outputs: Vec<RunApiNamedOutputRow>,
        next_offset: Option<usize>,
    },
    TerminalError {
        run_id: Uuid,
        status: RunStatus,
        failure: Failure,
    },
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunApiMetricProjectionRow {
    pub run_id: Uuid,
    pub metric_name: String,
    pub event_id: Option<u64>,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedRunLaunchCommand {
    pub idempotency_key: String,
    /// Lowercase SHA-256 digest of the semantic public launch request.
    pub request_digest: String,
    /// Present only when a currently running action launches an independent
    /// child Run. This capability is checked inside the create transaction.
    pub action_match: Option<ActionAttemptMatch>,
    /// Present only when an MCP Python kernel launches a Run; the grant and
    /// pinned Session are locked inside the launch transaction.
    pub mcp_repl: Option<super::session_api_authority::McpReplScope>,
    /// Identity-only pins for referenced outputs and artifacts in launch inputs.
    /// Resolved values live in the compiled input tree.
    pub input_lineage: Vec<RunInputLineageCreate>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreparedRunLaunchIdentity {
    pub lab_id: Uuid,
    pub principal_user_id: Uuid,
    pub idempotency_key: String,
    pub request_digest: String,
    pub action_match: Option<ActionAttemptMatch>,
    pub mcp_repl: Option<super::session_api_authority::McpReplScope>,
}

/// Durable result of accepting one public launch identity.
///
/// The root selection fence remains command-recovery state: it is required to
/// resume a browser Publish-and-Run reservation without following a later
/// attachment selection, but it is deliberately not part of `RunLaunchSource`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedRunLaunchReplay {
    pub run_id: Uuid,
    pub root_selection_fence: Option<RunAttachmentSelectionFence>,
}

/// Durable phase of the cluster-wide Publish-and-Run preparation owner.
///
/// A phase is a recovery checkpoint, not a second copy of Run state. External
/// Git work is always replayed through stable semantic endpoint command IDs;
/// the checkpoint only decides which earlier phase can be skipped safely.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunPreparationPhase {
    Reserved,
    Committing,
    Publishing,
    Finalizing,
    Completed,
    Failed,
}

impl RunPreparationPhase {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Reserved => "reserved",
            Self::Committing => "committing",
            Self::Publishing => "publishing",
            Self::Finalizing => "finalizing",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        match value {
            "reserved" => Some(Self::Reserved),
            "committing" => Some(Self::Committing),
            "publishing" => Some(Self::Publishing),
            "finalizing" => Some(Self::Finalizing),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// Exact public launch identity used to claim its reserved preparation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunPreparationIdentity {
    pub run_id: Uuid,
    pub idempotency_key: String,
    pub request_digest: String,
}

/// Fenced ownership capability for one bounded preparation lease.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunPreparationClaim {
    pub run_id: Uuid,
    pub fence_token: Uuid,
    pub fence_generation: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunPreparationClaimOutcome {
    Owned {
        claim: RunPreparationClaim,
        phase: RunPreparationPhase,
        commit_sha: Option<String>,
        preparation_snapshot: serde_json::Value,
    },
    Busy {
        phase: RunPreparationPhase,
        lease_expires_at: DateTime<Utc>,
    },
    Terminal {
        status: RunStatus,
    },
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunInputLineageCreate {
    /// Canonical JSON path within the launch input document.
    pub input_path: String,
    pub source_execution_output_id: Option<Uuid>,
    pub artifact_id: Option<Uuid>,
    #[serde(default)]
    pub upload_id: Option<Uuid>,
}
